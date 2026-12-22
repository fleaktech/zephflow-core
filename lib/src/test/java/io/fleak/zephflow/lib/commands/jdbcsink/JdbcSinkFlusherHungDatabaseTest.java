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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Once the pipeline terminates, a write to a database that stops answering, or stops reading, fails
 * at the flusher's deadline instead of blocking the terminate, which holds the pipeline lock,
 * indefinitely. Before that, writes keep waiting as long as the database takes.
 */
@Testcontainers
class JdbcSinkFlusherHungDatabaseTest extends JdbcSinkFlusherDeadlineTestSupport {
  @Test
  void aWriteBlockedByALockHeldElsewhereFailsAtTheDeadline() throws Exception {
    try (Connection lockHolder = lockEventsTable()) {
      JdbcSinkFlusher flusher = terminatingFlusher(POSTGRES.getJdbcUrl(), TIMEOUT);

      assertEquals(
          new Failure(DEADLINE_FAILURE, true),
          assertTimeoutPreemptively(LIMIT, () -> timedWrite(flusher, row("1"), TIMEOUT)));
    }
  }

  @Test
  void aWriteToAServerThatStopsReadingFailsAtTheDeadline() throws Exception {
    try (NonReadingPostgresServer server = new NonReadingPostgresServer()) {
      JdbcSinkFlusher flusher =
          terminatingFlusher(
              "jdbc:postgresql://127.0.0.1:"
                  + server.port()
                  + "/db?sslmode=disable&gssEncMode=disable",
              TIMEOUT);

      assertEquals(
          new Failure(DEADLINE_FAILURE, true),
          assertTimeoutPreemptively(
              LIMIT, () -> timedWrite(flusher, row("x".repeat(64 << 20)), TIMEOUT)));
    }
  }

  @Test
  void aSocketTimeoutTheUserSetInTheUrlIsKept() throws Exception {
    Duration userTimeout = Duration.ofSeconds(6);
    try (Connection lockHolder = lockEventsTable()) {
      JdbcSinkFlusher flusher =
          terminatingFlusher(
              POSTGRES.getJdbcUrl() + "&socketTimeout=" + userTimeout.toSeconds(), TIMEOUT);

      assertEquals(
          true,
          assertTimeoutPreemptively(LIMIT, () -> timedWrite(flusher, row("1"), userTimeout))
              .failedAtTheDeadline());
    }
  }

  record Written(String outcome, boolean outlastedTheDeadline) {}

  @Test
  void aWriteBeforeTerminationThatOutlastsTheDeadlineStillSucceeds() throws Exception {
    Duration lockHeldFor = TIMEOUT.plusSeconds(2);
    Connection lockHolder = lockEventsTable();
    Thread releaser =
        Thread.ofPlatform()
            .daemon()
            .start(
                () -> {
                  try (lockHolder) {
                    Thread.sleep(lockHeldFor);
                    lockHolder.rollback();
                  } catch (InterruptedException | SQLException e) {
                    throw new IllegalStateException(e);
                  }
                });
    JdbcSinkFlusher flusher = flusher(POSTGRES.getJdbcUrl(), TIMEOUT);
    long started = System.nanoTime();

    String outcome;
    try (flusher) {
      outcome = assertTimeoutPreemptively(LIMIT, () -> write(flusher, row("1")));
    } finally {
      releaser.join(LIMIT);
    }

    assertEquals(
        new Written("written", true),
        new Written(
            outcome, Duration.ofNanos(System.nanoTime() - started).compareTo(lockHeldFor) >= 0));
  }

  record LoginFailure(String failure, String cause) {

    static LoginFailure of(SQLException failure) {
      return new LoginFailure(
          failure.getClass().getSimpleName() + ": " + failure.getMessage(),
          failure.getCause() == null ? null : failure.getCause().getMessage());
    }
  }

  /**
   * The driver's login timeout and the termination deadline end together, and either can be noticed
   * first.
   */
  @Test
  void aLoginTheDriverEndsAtTheDeadlineFailsAsTheDeadlineDoes() throws Exception {
    Instant deadline = Instant.parse("2026-01-01T00:00:02Z");
    SQLException driverTimeout = new SQLException("Connection attempt timed out");
    JdbcSinkFlusher open = flusher(POSTGRES.getJdbcUrl(), TIMEOUT);
    JdbcSinkFlusher closed = flusher(POSTGRES.getJdbcUrl(), TIMEOUT);
    closed.close();

    assertEquals(
        List.of(
            new LoginFailure(LOGIN_DEADLINE_FAILURE, "Connection attempt timed out"),
            new LoginFailure(LOGIN_DEADLINE_FAILURE, "Connection attempt timed out"),
            new LoginFailure("SQLException: Connection attempt timed out", null),
            new LoginFailure("SQLException: Connection attempt timed out", null),
            new LoginFailure(
                "SQLException: The JDBC sink is closed", "Connection attempt timed out")),
        List.of(
            LoginFailure.of(open.loginFailure(driverTimeout, deadline, deadline)),
            LoginFailure.of(open.loginFailure(driverTimeout, deadline, deadline.plusMillis(5))),
            LoginFailure.of(open.loginFailure(driverTimeout, deadline, deadline.minusMillis(5))),
            LoginFailure.of(open.loginFailure(driverTimeout, null, deadline)),
            LoginFailure.of(closed.loginFailure(driverTimeout, deadline, deadline))));
  }

  @Test
  void aWriteBlockedWhenTerminationStartsEndsAtTheDeadline() throws Exception {
    try (Connection lockHolder = lockEventsTable()) {
      JdbcSinkFlusher flusher = flusher(POSTGRES.getJdbcUrl(), JdbcSinkFlusher.DESTINATION_TIMEOUT);
      ExecutorService writer = Executors.newSingleThreadExecutor();
      try {
        Future<String> write = writer.submit(() -> write(flusher, row("1")));
        awaitWriteWaitingOnALock();
        InFlight inFlight = terminateWhileInFlight(flusher, write);

        assertEquals(
            new InFlight("SQLTimeoutException: JDBC write did not finish", true),
            new InFlight(
                StringUtils.substringBefore(inFlight.failure(), " within"),
                inFlight.endedSoonAfterTheDeadline()));
      } finally {
        writer.shutdownNow();
      }
    }
  }

  @Test
  void aWriteBlockedWhenTheDeadlineIsBroughtEarlierEndsAtTheEarlierDeadline() throws Exception {
    try (Connection lockHolder = lockEventsTable()) {
      JdbcSinkFlusher flusher = flusher(POSTGRES.getJdbcUrl(), JdbcSinkFlusher.DESTINATION_TIMEOUT);
      ExecutorService writer = Executors.newSingleThreadExecutor();
      try {
        Future<String> write = writer.submit(() -> write(flusher, row("1")));
        awaitWriteWaitingOnALock();
        flusher.prepareForTermination(Instant.now().plus(LIMIT));
        InFlight inFlight = terminateWhileInFlight(flusher, write);

        assertEquals(
            new InFlight("SQLTimeoutException: JDBC write did not finish", true),
            new InFlight(
                StringUtils.substringBefore(inFlight.failure(), " within"),
                inFlight.endedSoonAfterTheDeadline()));
      } finally {
        writer.shutdownNow();
      }
    }
  }

  private static void awaitWriteWaitingOnALock() throws Exception {
    try (Connection observer =
            DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Statement statement = observer.createStatement()) {
      long deadline = System.nanoTime() + LIMIT.toNanos();
      while (System.nanoTime() < deadline) {
        try (var result =
            statement.executeQuery(
                "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'")) {
          result.next();
          if (result.getInt(1) > 0) {
            return;
          }
        }
        Thread.sleep(50);
      }
      throw new IllegalStateException("the write never waited on the lock");
    }
  }

  private static Connection lockEventsTable() throws SQLException {
    Connection lockHolder =
        DriverManager.getConnection(
            POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    try (Statement statement = lockHolder.createStatement()) {
      statement.execute("CREATE TABLE IF NOT EXISTS events (id TEXT)");
      lockHolder.setAutoCommit(false);
      statement.execute("LOCK TABLE events IN ACCESS EXCLUSIVE MODE");
    }
    return lockHolder;
  }

  /**
   * Completes a PostgreSQL login and answers the simple queries the driver sends after it, then
   * stops reading at the first other message, so a large enough send blocks.
   */
  private static class NonReadingPostgresServer implements AutoCloseable {
    private final ServerSocket serverSocket =
        new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    private final AtomicReference<Socket> client = new AtomicReference<>();

    NonReadingPostgresServer() throws IOException {
      Thread.ofPlatform().daemon().start(this::serveOneLogin);
    }

    int port() {
      return serverSocket.getLocalPort();
    }

    private void serveOneLogin() {
      try {
        Socket socket = serverSocket.accept();
        client.set(socket);
        DataInputStream input = new DataInputStream(socket.getInputStream());
        input.readFully(new byte[input.readInt() - 4]);
        DataOutputStream output = new DataOutputStream(socket.getOutputStream());
        output.writeByte('R');
        output.writeInt(8);
        output.writeInt(0);
        parameterStatus(output, "server_version", "16.0");
        parameterStatus(output, "client_encoding", "UTF8");
        parameterStatus(output, "DateStyle", "ISO, MDY");
        parameterStatus(output, "integer_datetimes", "on");
        parameterStatus(output, "standard_conforming_strings", "on");
        parameterStatus(output, "TimeZone", "UTC");
        output.writeByte('K');
        output.writeInt(12);
        output.writeInt(1);
        output.writeInt(1);
        output.writeByte('Z');
        output.writeInt(5);
        output.writeByte('I');
        output.flush();
        while (input.readByte() == 'Q') {
          input.readFully(new byte[input.readInt() - 4]);
          byte[] tag = "SET\0".getBytes(StandardCharsets.UTF_8);
          output.writeByte('C');
          output.writeInt(4 + tag.length);
          output.write(tag);
          output.writeByte('Z');
          output.writeInt(5);
          output.writeByte('I');
          output.flush();
        }
      } catch (IOException closedByTheTest) {
        // the connection ends when the test closes the server
      }
    }

    private static void parameterStatus(DataOutputStream output, String name, String value)
        throws IOException {
      byte[] nameBytes = name.getBytes(StandardCharsets.UTF_8);
      byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
      output.writeByte('S');
      output.writeInt(4 + nameBytes.length + 1 + valueBytes.length + 1);
      output.write(nameBytes);
      output.writeByte(0);
      output.write(valueBytes);
      output.writeByte(0);
    }

    @Override
    public void close() throws IOException {
      Socket socket = client.get();
      if (socket != null) socket.close();
      serverSocket.close();
    }
  }
}
