/**
 * Copyright 2025 Fleak Tech Inc.
 *
 * <p>Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
 * except in compliance with the License. You may obtain a copy of the License at
 *
 * <p>http://www.apache.org/licenses/LICENSE-2.0
 *
 * <p>Unless required by applicable law or agreed to in writing, software distributed under the
 * License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied. See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.fleak.zephflow.lib.commands.jdbcsink;

import com.google.common.annotations.VisibleForTesting;
import io.fleak.zephflow.lib.commands.jdbcsource.JdbcConnections;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.SinkDataSizeEstimator;
import io.fleak.zephflow.lib.utils.SqlIdentifiers;
import java.io.IOException;
import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class JdbcSinkFlusher implements SimpleSinkCommand.Flusher<Map<String, Object>> {

  /**
   * How long a login may take, and, once the pipeline terminates, a write with its commit, unless
   * the connection has a network timeout of its own, such as a {@code socketTimeout} in the URL, or
   * less time remains until the termination deadline. The terminating thread holds the pipeline
   * lock, and a database that stops answering or reading would otherwise block it indefinitely:
   * PgJDBC sets no socket or login timeout by default, and no socket timeout bounds a send the
   * server does not read.
   */
  static final Duration DESTINATION_TIMEOUT = Duration.ofMinutes(2);

  private static final ScheduledThreadPoolExecutor WRITE_DEADLINES = newWriteDeadlines();

  private final String jdbcUrl;
  private final String username;
  private final String password;
  private final String tableName;
  private final String schemaName;
  private final JdbcSinkDto.WriteMode writeMode;
  private final List<String> upsertKeyColumns;
  private final Duration destinationTimeout;

  private Connection connection;
  private Duration writeDeadline;
  private volatile Instant terminationDeadline;

  public JdbcSinkFlusher(
      String jdbcUrl,
      String username,
      String password,
      String tableName,
      String schemaName,
      JdbcSinkDto.WriteMode writeMode,
      List<String> upsertKeyColumns) {
    this(
        jdbcUrl,
        username,
        password,
        tableName,
        schemaName,
        writeMode,
        upsertKeyColumns,
        DESTINATION_TIMEOUT);
  }

  JdbcSinkFlusher(
      String jdbcUrl,
      String username,
      String password,
      String tableName,
      String schemaName,
      JdbcSinkDto.WriteMode writeMode,
      List<String> upsertKeyColumns,
      Duration destinationTimeout) {
    this.jdbcUrl = jdbcUrl;
    this.username = username;
    this.password = password;
    this.tableName = tableName;
    this.schemaName = schemaName;
    this.writeMode = writeMode;
    this.upsertKeyColumns = upsertKeyColumns;
    this.destinationTimeout = destinationTimeout;
  }

  @Override
  public SimpleSinkCommand.FlushResult flush(
      SimpleSinkCommand.PreparedInputEvents<Map<String, Object>> preparedInputEvents,
      Map<String, String> metricTags)
      throws Exception {
    return flushInternal(preparedInputEvents, false);
  }

  @Override
  public SimpleSinkCommand.FlushResult flushBounded(
      SimpleSinkCommand.PreparedInputEvents<Map<String, Object>> preparedInputEvents,
      Map<String, String> metricTags,
      io.fleak.zephflow.api.execution.ExecutionHooks hooks)
      throws Exception {
    SimpleSinkCommand.requireBoundedWriteAllowed(preparedInputEvents.preparedList().size(), hooks);
    return flushInternal(preparedInputEvents, true);
  }

  private SimpleSinkCommand.FlushResult flushInternal(
      SimpleSinkCommand.PreparedInputEvents<Map<String, Object>> preparedInputEvents,
      boolean bounded)
      throws Exception {
    List<Map<String, Object>> data = preparedInputEvents.preparedList();
    if (data.isEmpty()) {
      return new SimpleSinkCommand.FlushResult(0, 0, List.of());
    }

    Instant deadline = terminationDeadline;
    ensureConnection(deadline);
    if (deadline == null) {
      return write(data, bounded);
    }
    Duration writeBound = boundedBy(writeDeadline, deadline);
    WriteUnderDeadline write = new WriteUnderDeadline(connection);
    ScheduledFuture<?> abortTask =
        WRITE_DEADLINES.schedule(
            write::abortIfUnfinished, writeBound.toMillis(), TimeUnit.MILLISECONDS);
    try {
      return write(data, bounded);
    } catch (Exception e) {
      if (!finish(write, abortTask)) throw e;
      throw new SQLTimeoutException(
          "JDBC write did not finish within " + writeBound + "; the connection was aborted", e);
    } finally {
      finish(write, abortTask);
    }
  }

  /** {@code timeout}, or less when less time remains until {@code deadline}. */
  private static Duration boundedBy(Duration timeout, Instant deadline) throws SQLTimeoutException {
    if (deadline == null) {
      return timeout;
    }
    Duration remaining = Duration.between(Instant.now(), deadline);
    if (!remaining.isPositive()) {
      throw new SQLTimeoutException("The termination deadline has passed");
    }
    return remaining.compareTo(timeout) < 0 ? remaining : timeout;
  }

  /** Ends the write; its connection, if aborted, is dropped, so the next write opens another. */
  private boolean finish(WriteUnderDeadline write, ScheduledFuture<?> deadline) {
    deadline.cancel(false);
    boolean aborted = write.finish();
    if (aborted) {
      connection = null;
    }
    return aborted;
  }

  private SimpleSinkCommand.FlushResult write(List<Map<String, Object>> data, boolean bounded)
      throws Exception {
    boolean originalAutoCommit = connection.getAutoCommit();
    connection.setAutoCommit(false);
    try {
      List<String> columns = new ArrayList<>(data.getFirst().keySet());
      String sql = buildSql(columns);

      long flushedDataSize = 0;
      try (PreparedStatement statement = connection.prepareStatement(sql)) {
        for (Map<String, Object> row : data) {
          for (int index = 0; index < columns.size(); index++) {
            Object value = row.get(columns.get(index));
            statement.setObject(index + 1, value);
            flushedDataSize += SinkDataSizeEstimator.estimateValueBytes(value);
          }
          // nosemgrep: java.lang.security.audit.formatted-sql-string.formatted-sql-string
          statement.addBatch();
        }
        // nosemgrep: java.lang.security.audit.formatted-sql-string.formatted-sql-string
        statement.executeBatch();
      }

      connection.commit();
      log.debug("Flushed {} rows ({} bytes) to JDBC sink", data.size(), flushedDataSize);
      return new SimpleSinkCommand.FlushResult(data.size(), flushedDataSize, List.of());
    } catch (Exception e) {
      try {
        connection.rollback();
      } catch (SQLException rollbackEx) {
        if (!bounded) log.warn("Failed to rollback transaction", rollbackEx);
      }
      throw e;
    } finally {
      try {
        connection.setAutoCommit(originalAutoCommit);
      } catch (SQLException e) {
        if (!bounded) log.warn("Failed to restore auto-commit", e);
      }
    }
  }

  @Override
  public void prepareForTermination(Instant deadline) {
    terminationDeadline = deadline;
  }

  @VisibleForTesting
  static int queuedDeadlines() {
    return WRITE_DEADLINES.getQueue().size();
  }

  @Override
  public void close() throws IOException {
    if (connection != null) {
      try {
        connection.close();
      } catch (SQLException e) {
        throw new IOException("Failed to close JDBC connection", e);
      }
      connection = null;
    }
  }

  private void ensureConnection(Instant deadline) throws SQLException {
    if (connection != null && !connection.isClosed()) {
      return;
    }
    Connection opened =
        JdbcConnections.open(jdbcUrl, username, password, boundedBy(destinationTimeout, deadline));
    try {
      writeDeadline = networkTimeoutOrDefault(opened);
    } catch (SQLException | RuntimeException e) {
      try {
        opened.close();
      } catch (SQLException closeFailure) {
        e.addSuppressed(closeFailure);
      }
      throw e;
    }
    connection = opened;
  }

  private Duration networkTimeoutOrDefault(Connection opened) throws SQLException {
    try {
      int networkTimeoutMillis = opened.getNetworkTimeout();
      return networkTimeoutMillis > 0
          ? Duration.ofMillis(networkTimeoutMillis)
          : destinationTimeout;
    } catch (SQLFeatureNotSupportedException e) {
      return destinationTimeout;
    }
  }

  private static ScheduledThreadPoolExecutor newWriteDeadlines() {
    ScheduledThreadPoolExecutor deadlines =
        new ScheduledThreadPoolExecutor(
            1, Thread.ofPlatform().daemon().name("jdbc-sink-write-deadline").factory());
    deadlines.setRemoveOnCancelPolicy(true);
    return deadlines;
  }

  /**
   * A write whose connection is aborted once its deadline passes, unless it has finished. The abort
   * runs on its own thread: a driver's abort may itself block, as MariaDB's opens a connection to
   * send KILL, and must not hold up other writes' deadlines.
   */
  private static final class WriteUnderDeadline {
    private final Connection connection;
    private boolean finished;
    private boolean aborted;

    WriteUnderDeadline(Connection connection) {
      this.connection = connection;
    }

    /** Returns whether the deadline aborted the connection first. */
    synchronized boolean finish() {
      finished = true;
      return aborted;
    }

    void abortIfUnfinished() {
      synchronized (this) {
        if (finished) {
          return;
        }
        aborted = true;
      }
      Thread.ofPlatform().daemon().name("jdbc-sink-abort").start(this::abort);
    }

    private void abort() {
      try {
        connection.abort(Runnable::run);
      } catch (SQLException | RuntimeException e) {
        log.warn("Failed to abort a JDBC write past its deadline", e);
      }
    }
  }

  String buildSql(List<String> columns) {
    String qualifiedTable = SqlIdentifiers.qualifiedTable(schemaName, tableName);
    String columnList =
        columns.stream().map(JdbcSinkFlusher::quoteColumn).collect(Collectors.joining(", "));
    String placeholders = columns.stream().map(column -> "?").collect(Collectors.joining(", "));

    if (writeMode == JdbcSinkDto.WriteMode.UPSERT) {
      String conflictColumns =
          upsertKeyColumns.stream()
              .map(JdbcSinkFlusher::quoteColumn)
              .collect(Collectors.joining(", "));
      List<String> nonKeyColumns =
          columns.stream().filter(column -> !upsertKeyColumns.contains(column)).toList();
      String updateSet =
          nonKeyColumns.stream()
              .map(column -> quoteColumn(column) + " = EXCLUDED." + quoteColumn(column))
              .collect(Collectors.joining(", "));

      if (updateSet.isEmpty()) {
        return String.format(
            "INSERT INTO %s (%s) VALUES (%s) ON CONFLICT (%s) DO NOTHING",
            qualifiedTable, columnList, placeholders, conflictColumns);
      }
      return String.format(
          "INSERT INTO %s (%s) VALUES (%s) ON CONFLICT (%s) DO UPDATE SET %s",
          qualifiedTable, columnList, placeholders, conflictColumns, updateSet);
    }

    return String.format(
        "INSERT INTO %s (%s) VALUES (%s)", qualifiedTable, columnList, placeholders);
  }

  private static String quoteColumn(String column) {
    return SqlIdentifiers.quote(column, "column name");
  }
}
