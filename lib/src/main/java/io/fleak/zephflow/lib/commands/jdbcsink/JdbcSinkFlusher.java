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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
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

  private static final String LOGIN_DID_NOT_FINISH =
      "JDBC login did not finish by the termination deadline";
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
  private final Object terminationLock = new Object();
  // Guarded by terminationLock: termination and close end the login or write in flight
  private Instant terminationDeadline;
  private InFlightOperation inFlight;
  private boolean closed;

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
    InFlightOperation write = new InFlightOperation(() -> abort(writing));
    start(write, writeDeadline);
    try {
      return write(data, bounded);
    } catch (Exception e) {
      if (!end(write)) throw e;
      throw new SQLTimeoutException(
          "JDBC write did not finish within " + write.armedAfter() + "; the connection was aborted",
          e);
    } finally {
      if (end(write)) {
        connection = null;
      }
    }
  }

  /**
   * Makes {@code operation} the one in flight. Once termination has started it is armed to abort
   * after {@code ownBound}, or at the termination deadline if that comes first.
   *
   * @return the termination deadline, or null before termination starts
   */
  private Instant start(InFlightOperation operation, Duration ownBound) throws SQLException {
    synchronized (terminationLock) {
      if (closed) {
        throw closedFailure();
      }
      Instant deadline = terminationDeadline;
      if (deadline != null && !deadline.isAfter(operation.startedAt())) {
        throw new SQLTimeoutException("The termination deadline has passed");
      }
      inFlight = operation;
      if (deadline != null) {
        Instant ownLimit = operation.startedAt().plus(ownBound);
        operation.armAt(ownLimit.isBefore(deadline) ? ownLimit : deadline);
      }
      return deadline;
    }
  }

  /** Returns whether the operation was aborted before it ended. */
  private boolean end(InFlightOperation operation) {
    synchronized (terminationLock) {
      if (inFlight == operation) {
        inFlight = null;
      }
    }
    return operation.finish();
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
    synchronized (terminationLock) {
      if (terminationDeadline != null && !deadline.isBefore(terminationDeadline)) {
        return;
      }
      terminationDeadline = deadline;
      if (inFlight != null) {
        inFlight.armAt(deadline);
      }
    }
  }

  @VisibleForTesting
  static int queuedDeadlines() {
    return WRITE_DEADLINES.getQueue().size();
  }

  /** Ends a login or write in flight now; a connection its login opens later is closed. */
  @Override
  public void close() throws IOException {
    Connection open;
    synchronized (terminationLock) {
      closed = true;
      if (inFlight != null) {
        inFlight.armAt(Instant.now());
      }
      open = connection;
      connection = null;
    }
    if (open == null) {
      return;
    }
    try {
      open.close();
    } catch (SQLException e) {
      throw new IOException("Failed to close JDBC connection", e);
    }
  }

  private static SQLException closedFailure() {
    return new SQLException("The JDBC sink is closed");
  }

  private void ensureConnection() throws SQLException {
    if (connection != null && !connection.isClosed()) {
      return;
    }
    Connection opened = login();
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
    synchronized (terminationLock) {
      if (!closed) {
        connection = opened;
        return;
      }
    }
    closeAbandoned(opened);
    throw closedFailure();
  }

  /**
   * Logs in on a thread of its own, so termination can end the wait at its deadline whatever login
   * timeout the URL or the driver sets, as SQL Server's 30 s default or PgJDBC's loginTimeout=0
   * would otherwise hold it longer, and close ends it at once. A connection that arrives after that
   * is closed.
   *
   * <p>Known limit: a login that timed out at the deadline leaves its daemon thread blocked on the
   * socket until the peer or the process closes it; it does not hold up the JVM's exit.
   */
  private Connection login() throws SQLException {
    CompletableFuture<Connection> login = new CompletableFuture<>();
    InFlightOperation operation =
        new InFlightOperation(() -> login.completeExceptionally(loginEndedEarly()));
    Instant deadline = start(operation, destinationTimeout);
    Duration loginTimeout = destinationTimeout;
    Instant endsAt = null;
    if (deadline != null) {
      Instant now = Instant.now();
      Duration remaining = Duration.between(now, deadline);
      loginTimeout = remaining.compareTo(destinationTimeout) < 0 ? remaining : destinationTimeout;
      // In whole milliseconds, as the driver is given it: its timeout never ends before this
      endsAt = now.plusMillis(loginTimeout.toMillis());
    }
    Duration driverLoginTimeout = loginTimeout;
    Instant driverLoginEndsAt = endsAt;
    try {
      Thread.ofPlatform()
          .daemon()
          .name("jdbc-sink-login")
          .start(() -> openFor(login, driverLoginTimeout, driverLoginEndsAt));
      return login.get();
    } catch (ExecutionException e) {
      switch (e.getCause()) {
        case SQLException failure -> throw failure;
        case RuntimeException failure -> throw failure;
        case Error failure -> throw failure;
        default -> throw new SQLException("JDBC login failed", e.getCause());
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      abandonLogin(login, e);
      throw new SQLException("Interrupted while logging in", e);
    } finally {
      end(operation);
    }
  }

  private SQLException loginEndedEarly() {
    synchronized (terminationLock) {
      return closed ? closedFailure() : new SQLTimeoutException(LOGIN_DID_NOT_FINISH);
    }
  }

  /** Gives up on a login; a connection it already delivered is closed, not leaked. */
  @VisibleForTesting
  static void abandonLogin(CompletableFuture<Connection> login, Throwable cause) {
    if (!login.completeExceptionally(cause) && login.state() == Future.State.SUCCESS) {
      closeAbandoned(login.resultNow());
    }
  }

  private static void closeAbandoned(Connection connection) {
    try {
      connection.close();
    } catch (SQLException | RuntimeException e) {
      log.warn("Failed to close an abandoned JDBC connection", e);
    }
  }

  private void openFor(CompletableFuture<Connection> login, Duration loginTimeout, Instant endsAt) {
    try {
      Connection opened = JdbcConnections.open(jdbcUrl, username, password, loginTimeout);
      if (!login.complete(opened)) {
        closeAbandoned(opened);
      }
    } catch (SQLException e) {
      login.completeExceptionally(loginFailure(e, endsAt, Instant.now()));
    } catch (RuntimeException | Error e) {
      login.completeExceptionally(e);
    }
  }

  /**
   * The failure of a login the driver ended. The driver's login timeout and the termination
   * deadline end together and either can be noticed first, so a login the driver ends once that
   * time has come failed as the deadline, or a close before it, makes it fail.
   */
  @VisibleForTesting
  SQLException loginFailure(SQLException failure, Instant endsAt, Instant now) {
    if (endsAt == null || now.isBefore(endsAt)) {
      return failure;
    }
    SQLException endedEarly = loginEndedEarly();
    endedEarly.initCause(failure);
    return endedEarly;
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
   * Aborts the connection of a write past its deadline. The abort runs on its own thread: a
   * driver's abort may itself block, and must not hold up other writes' deadlines.
   *
   * <p>Known limit: MariaDB's abort opens a second connection to send KILL; when the server answers
   * on neither, the abort itself can hang, and only Grid's kill of the process ends it.
   */
  private static void abort(Connection connection) {
    try {
      connection.abort(Runnable::run);
    } catch (SQLException | RuntimeException e) {
      log.warn("Failed to abort a JDBC write past its deadline", e);
    }
  }

  /**
   * A login or write that is aborted at the time it is armed for, unless it has finished first.
   * Termination arms the one in flight when it starts; one started after is armed when it starts.
   */
  private static final class InFlightOperation {
    private final Runnable abort;
    private final Instant startedAt = Instant.now();
    private Instant abortAt;
    private ScheduledFuture<?> abortTask;
    private boolean finished;
    private boolean aborted;

    InFlightOperation(Runnable abort) {
      this.abort = abort;
    }

    Instant startedAt() {
      return startedAt;
    }

    synchronized Duration armedAfter() {
      return Duration.between(startedAt, abortAt);
    }

    /** Arms the abort for {@code time}, unless it finished or is armed for earlier. */
    synchronized void armAt(Instant time) {
      if (finished || (abortAt != null && !time.isBefore(abortAt))) {
        return;
      }
      if (abortTask != null) {
        abortTask.cancel(false);
      }
      abortAt = time;
      abortTask =
          WRITE_DEADLINES.schedule(
              this::abortIfUnfinished,
              Math.max(0, Duration.between(Instant.now(), time).toMillis()),
              TimeUnit.MILLISECONDS);
    }

    /** Disarms the abort; returns whether it ran first. */
    synchronized boolean finish() {
      finished = true;
      if (abortTask != null) {
        abortTask.cancel(false);
      }
      return aborted;
    }

    private void abortIfUnfinished() {
      synchronized (this) {
        if (finished) {
          return;
        }
        aborted = true;
      }
      Thread.ofPlatform().daemon().name("jdbc-sink-abort").start(abort);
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
