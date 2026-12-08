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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;
import org.mockito.invocation.Invocation;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * A write to a database that stops answering, or stops reading, fails at the flusher's deadline
 * instead of blocking its caller, such as a terminate that holds the pipeline lock, indefinitely.
 */
@Testcontainers
class JdbcSinkFlusherHungDatabaseTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(2);
  private static final Duration LIMIT = Duration.ofSeconds(30);
  private static final Duration SLACK = Duration.ofSeconds(3);
  private static final String DEADLINE_FAILURE =
      "SQLTimeoutException: JDBC write did not finish within PT2S; the connection was aborted";

  @Container
  static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

  record Failure(String failure, boolean failedAtTheDeadline) {}

  @Test
  void aWriteBlockedByALockHeldElsewhereFailsAtTheDeadline() throws Exception {
    try (Connection lockHolder = lockEventsTable()) {
      JdbcSinkFlusher flusher = flusher(POSTGRES.getJdbcUrl());

      assertEquals(
          new Failure(DEADLINE_FAILURE, true),
          assertTimeoutPreemptively(LIMIT, () -> timedWrite(flusher, row("1"), TIMEOUT)));
    }
  }

  @Test
  void aWriteToAServerThatStopsReadingFailsAtTheDeadline() throws Exception {
    try (NonReadingPostgresServer server = new NonReadingPostgresServer()) {
      JdbcSinkFlusher flusher =
          flusher(
              "jdbc:postgresql://127.0.0.1:"
                  + server.port()
                  + "/db?sslmode=disable&gssEncMode=disable");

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
          flusher(POSTGRES.getJdbcUrl() + "&socketTimeout=" + userTimeout.toSeconds());

      assertEquals(
          true,
          assertTimeoutPreemptively(LIMIT, () -> timedWrite(flusher, row("1"), userTimeout))
              .failedAtTheDeadline());
    }
  }

  record Reconnection(int connectionsOpened, boolean firstConnectionClosed) {}

  @Test
  void aConnectionThatCannotBeConfiguredIsClosedAndNotReused() throws Exception {
    Connection broken = brokenConnection();
    BrokenConnectionsDriver driver = new BrokenConnectionsDriver(broken, brokenConnection());
    DriverManager.registerDriver(driver);
    try {
      JdbcSinkFlusher flusher = flusher(BrokenConnectionsDriver.URL);
      write(flusher, row("1"));
      write(flusher, row("1"));

      assertEquals(
          new Reconnection(2, true),
          new Reconnection(driver.opened.get(), calls(broken, "close") > 0));
    } finally {
      DriverManager.deregisterDriver(driver);
    }
  }

  private static int calls(Object mock, String method) {
    return (int)
        mockingDetails(mock).getInvocations().stream()
            .map(Invocation::getMethod)
            .filter(invoked -> invoked.getName().equals(method))
            .count();
  }

  private static Connection brokenConnection() throws SQLException {
    Connection connection = mock(Connection.class);
    when(connection.getNetworkTimeout()).thenThrow(new SQLException("connection is broken"));
    doThrow(new SQLException("connection is broken"))
        .when(connection)
        .setNetworkTimeout(any(), anyInt());
    return connection;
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

  private static Map<String, Object> row(String id) {
    return Map.of("id", id);
  }

  private static JdbcSinkFlusher flusher(String jdbcUrl) {
    return new JdbcSinkFlusher(
        jdbcUrl,
        POSTGRES.getUsername(),
        POSTGRES.getPassword(),
        "events",
        null,
        JdbcSinkDto.WriteMode.INSERT,
        List.of(),
        TIMEOUT);
  }

  private static Failure timedWrite(
      JdbcSinkFlusher flusher, Map<String, Object> row, Duration deadline) throws IOException {
    long started = System.nanoTime();
    try (flusher) {
      String failure = write(flusher, row);
      Duration waited = Duration.ofNanos(System.nanoTime() - started);
      return new Failure(
          failure, waited.compareTo(deadline) >= 0 && waited.compareTo(deadline.plus(SLACK)) < 0);
    }
  }

  private static String write(JdbcSinkFlusher flusher, Map<String, Object> row) {
    SimpleSinkCommand.PreparedInputEvents<Map<String, Object>> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    events.add((RecordFleakData) FleakData.wrap(Map.of("id", 1)), row);
    try {
      flusher.flush(events, Map.of());
      return "written";
    } catch (Exception e) {
      return e.getClass().getSimpleName() + ": " + e.getMessage();
    }
  }

  /** Hands out the given connections, one per connect. */
  private static class BrokenConnectionsDriver implements Driver {
    static final String URL = "jdbc:fleak-unconfigurable:db";
    final AtomicInteger opened = new AtomicInteger();
    private final List<Connection> connections;

    BrokenConnectionsDriver(Connection... connections) {
      this.connections = List.of(connections);
    }

    @Override
    public Connection connect(String url, Properties info) {
      return acceptsURL(url) ? connections.get(opened.getAndIncrement()) : null;
    }

    @Override
    public boolean acceptsURL(String url) {
      return URL.equals(url);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
      return new DriverPropertyInfo[0];
    }

    @Override
    public int getMajorVersion() {
      return 1;
    }

    @Override
    public int getMinorVersion() {
      return 0;
    }

    @Override
    public boolean jdbcCompliant() {
      return false;
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
      throw new SQLFeatureNotSupportedException();
    }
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
