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

import io.fleak.zephflow.lib.commands.jdbcsource.JdbcConnections;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.SinkDataSizeEstimator;
import io.fleak.zephflow.lib.utils.SqlIdentifiers;
import java.io.IOException;
import java.sql.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class JdbcSinkFlusher implements SimpleSinkCommand.Flusher<Map<String, Object>> {

  /**
   * How long a login, or a write with its commit, may take before it fails, unless the connection
   * has a network timeout of its own, such as a {@code socketTimeout} in the URL. A database that
   * stops answering or reading would otherwise block the write, and the pipeline with it,
   * indefinitely: PgJDBC sets no socket or login timeout by default, and no socket timeout bounds a
   * send the server does not read.
   */
  static final Duration DESTINATION_TIMEOUT = Duration.ofMinutes(2);

  private static final ScheduledExecutorService WRITE_DEADLINES =
      Executors.newSingleThreadScheduledExecutor(
          Thread.ofPlatform().daemon().name("jdbc-sink-write-deadline").factory());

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

    ensureConnection();
    Connection writing = connection;
    AtomicBoolean aborted = new AtomicBoolean();
    ScheduledFuture<?> deadline =
        WRITE_DEADLINES.schedule(
            () -> abort(writing, aborted), writeDeadline.toMillis(), TimeUnit.MILLISECONDS);
    try {
      return write(data, bounded);
    } catch (Exception e) {
      if (!aborted.get()) throw e;
      throw new SQLTimeoutException(
          "JDBC write did not finish within " + writeDeadline + "; the connection was aborted", e);
    } finally {
      deadline.cancel(false);
    }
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

  private void ensureConnection() throws SQLException {
    if (connection != null && !connection.isClosed()) {
      return;
    }
    Connection opened = JdbcConnections.open(jdbcUrl, username, password, destinationTimeout);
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

  /** Closes the connection under a write that is past its deadline, so the write fails. */
  private static void abort(Connection writing, AtomicBoolean aborted) {
    aborted.set(true);
    try {
      writing.abort(Runnable::run);
    } catch (SQLException | RuntimeException e) {
      log.warn("Failed to abort a JDBC write past its deadline", e);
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
