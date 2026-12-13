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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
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
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Test;
import org.mockito.invocation.Invocation;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Once the pipeline terminates, a write to a database that stops answering, or stops reading, fails
 * at the flusher's deadline instead of blocking the terminate, which holds the pipeline lock,
 * indefinitely. Before that, writes keep waiting as long as the database takes.
 */
@Testcontainers
class JdbcSinkFlusherHungDatabaseTest {

  private static final String LOGIN_DEADLINE_FAILURE =
      "SQLTimeoutException: JDBC login did not finish by the termination deadline";
  private static final Duration TIMEOUT = Duration.ofSeconds(2);
  private static final Duration SHORT_TIMEOUT = Duration.ofMillis(300);
  private static final Duration LIMIT = Duration.ofSeconds(30);
  private static final Duration SLACK = Duration.ofSeconds(3);
  private static final String DEADLINE_FAILURE =
      "SQLTimeoutException: JDBC write did not finish within PT2S; the connection was aborted";
  private static final String SHORT_DEADLINE_FAILURE =
      "SQLTimeoutException: JDBC write did not finish within PT0.3S; the connection was aborted";

  @Container
  static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

  record Failure(String failure, boolean failedAtTheDeadline) {}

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

  @Test
  void anAbortThatBlocksDoesNotHoldUpAnotherWritesDeadline() throws Exception {
    CountDownLatch firstAbortStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstAbort = new CountDownLatch(1);
    CountDownLatch secondAborted = new CountDownLatch(1);
    ScriptedDriver firstDriver =
        new ScriptedDriver(
            "jdbc:fleak-scripted:blocking-abort",
            scriptedConnection(
                () -> {
                  firstAbortStarted.await();
                  throw new SQLException("connection aborted");
                },
                () -> {
                  firstAbortStarted.countDown();
                  awaitUninterruptibly(releaseFirstAbort);
                }));
    ScriptedDriver secondDriver =
        new ScriptedDriver(
            "jdbc:fleak-scripted:other-pipeline",
            scriptedConnection(
                () -> {
                  secondAborted.await();
                  throw new SQLException("connection aborted");
                },
                secondAborted::countDown));
    DriverManager.registerDriver(firstDriver);
    DriverManager.registerDriver(secondDriver);
    try {
      String first =
          assertTimeoutPreemptively(
              LIMIT, () -> write(terminatingFlusher(firstDriver.url, SHORT_TIMEOUT), row("1")));
      String second =
          assertTimeoutPreemptively(
              Duration.ofSeconds(10),
              () -> write(terminatingFlusher(secondDriver.url, SHORT_TIMEOUT), row("1")));

      assertEquals(List.of(SHORT_DEADLINE_FAILURE, SHORT_DEADLINE_FAILURE), List.of(first, second));
    } finally {
      releaseFirstAbort.countDown();
      DriverManager.deregisterDriver(firstDriver);
      DriverManager.deregisterDriver(secondDriver);
    }
  }

  record Writes(String first, String second, int connectionsOpened, int abortsOfTheSecond) {}

  @Test
  void aDeadlineThatFiresAsItsWriteFinishesAbortsNoLaterWrite() throws Exception {
    AtomicBoolean firstAborted = new AtomicBoolean();
    CountDownLatch firstAbortStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstAbort = new CountDownLatch(1);
    AtomicInteger abortsOfTheSecond = new AtomicInteger();
    ScriptedDriver driver =
        new ScriptedDriver(
            "jdbc:fleak-scripted:late-deadline",
            scriptedConnection(
                () -> {
                  if (firstAborted.get()) throw new SQLException("connection aborted");
                  firstAbortStarted.await();
                  return new int[] {1};
                },
                () -> {
                  firstAborted.set(true);
                  firstAbortStarted.countDown();
                  awaitUninterruptibly(releaseFirstAbort);
                }),
            scriptedConnection(() -> new int[] {1}, abortsOfTheSecond::incrementAndGet));
    DriverManager.registerDriver(driver);
    try {
      JdbcSinkFlusher flusher = terminatingFlusher(driver.url, SHORT_TIMEOUT);
      String first = assertTimeoutPreemptively(LIMIT, () -> write(flusher, row("1")));
      String second = assertTimeoutPreemptively(LIMIT, () -> write(flusher, row("2")));

      assertEquals(
          new Writes("written", "written", 2, 0),
          new Writes(first, second, driver.opened.get(), abortsOfTheSecond.get()));
    } finally {
      releaseFirstAbort.countDown();
      DriverManager.deregisterDriver(driver);
    }
  }

  @Test
  void aFinishedWriteLeavesNoDeadlineQueued() throws Exception {
    ScriptedDriver driver =
        new ScriptedDriver(
            "jdbc:fleak-scripted:quick", scriptedConnection(() -> new int[] {1}, () -> {}));
    DriverManager.registerDriver(driver);
    try {
      String written = write(terminatingFlusher(driver.url, TIMEOUT), row("1"));

      assertEquals(List.of("written", 0), List.of(written, JdbcSinkFlusher.queuedDeadlines()));
    } finally {
      DriverManager.deregisterDriver(driver);
    }
  }

  record TerminationLogin(String failure, boolean failedBeforeTheDestinationTimeout) {}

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
  void aLoginAfterTerminationStartsEndsAtTheTerminationDeadline() throws Exception {
    try (ServerSocket silentServer = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      JdbcSinkFlusher flusher =
          flusher(
              "jdbc:postgresql://127.0.0.1:"
                  + silentServer.getLocalPort()
                  + "/db?sslmode=disable&gssEncMode=disable",
              JdbcSinkFlusher.DESTINATION_TIMEOUT);
      flusher.prepareForTermination(Instant.now().plus(TIMEOUT));
      long started = System.nanoTime();

      String failure = assertTimeoutPreemptively(LIMIT, () -> write(flusher, row("1")));

      assertEquals(
          new TerminationLogin(LOGIN_DEADLINE_FAILURE, true),
          new TerminationLogin(
              failure,
              Duration.ofNanos(System.nanoTime() - started).compareTo(TIMEOUT.plus(SLACK)) < 0));
    }
  }

  @Test
  void aWriteAfterTheTerminationDeadlineFailsWithoutConnecting() throws Exception {
    ScriptedDriver driver =
        new ScriptedDriver(
            "jdbc:fleak-scripted:past-deadline", scriptedConnection(() -> new int[] {1}, () -> {}));
    DriverManager.registerDriver(driver);
    try {
      JdbcSinkFlusher flusher = flusher(driver.url, TIMEOUT);
      flusher.prepareForTermination(Instant.now().minusSeconds(1));

      assertEquals(
          List.of("SQLTimeoutException: The termination deadline has passed", 0),
          List.of(write(flusher, row("1")), driver.opened.get()));
    } finally {
      DriverManager.deregisterDriver(driver);
    }
  }

  record InFlight(String failure, boolean endedSoonAfterTheDeadline) {}

  @Test
  void aLoginInProgressWhenTerminationStartsEndsAtTheDeadline() throws Exception {
    try (ServerSocket silentServer = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      silentServer.setSoTimeout((int) LIMIT.toMillis());
      JdbcSinkFlusher flusher =
          flusher(silentPostgresUrl(silentServer, ""), JdbcSinkFlusher.DESTINATION_TIMEOUT);
      ExecutorService writer = Executors.newSingleThreadExecutor();
      Future<String> write = writer.submit(() -> write(flusher, row("1")));
      try (Socket login = silentServer.accept()) {
        assertEquals(
            new InFlight(LOGIN_DEADLINE_FAILURE, true), terminateWhileInFlight(flusher, write));
      } finally {
        writer.shutdownNow();
      }
    }
  }

  @Test
  void aLoginTheUrlLeavesUnboundedEndsAtTheTerminationDeadline() throws Exception {
    try (ServerSocket silentServer = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      JdbcSinkFlusher flusher =
          flusher(silentPostgresUrl(silentServer, "&loginTimeout=0"), TIMEOUT);
      flusher.prepareForTermination(Instant.now().plus(TIMEOUT));
      long started = System.nanoTime();

      String failure = assertTimeoutPreemptively(LIMIT, () -> write(flusher, row("1")));

      assertEquals(
          new InFlight(LOGIN_DEADLINE_FAILURE, true),
          new InFlight(
              failure,
              Duration.ofNanos(System.nanoTime() - started).compareTo(TIMEOUT.plus(SLACK)) < 0));
    }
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

  @Test
  void aWriteAfterALoginThatBeganBeforeTerminationEndsAtTheDeadline() throws Exception {
    CountDownLatch aborted = new CountDownLatch(1);
    ScriptedDriver driver =
        new ScriptedDriver(
            "jdbc:fleak-scripted:login-before-termination",
            scriptedConnection(
                () -> {
                  aborted.await();
                  throw new SQLException("connection aborted");
                },
                aborted::countDown));
    driver.holdConnects();
    DriverManager.registerDriver(driver);
    ExecutorService writer = Executors.newSingleThreadExecutor();
    try {
      JdbcSinkFlusher flusher = flusher(driver.url, JdbcSinkFlusher.DESTINATION_TIMEOUT);
      Future<String> write = writer.submit(() -> write(flusher, row("1")));
      assertTrue(driver.connecting.await(10, TimeUnit.SECONDS), "the login never started");
      flusher.prepareForTermination(Instant.now().plus(TIMEOUT));
      driver.releaseConnects.countDown();

      assertEquals(
          "SQLTimeoutException: JDBC write did not finish",
          StringUtils.substringBefore(write.get(LIMIT.toSeconds(), TimeUnit.SECONDS), " within"));
    } finally {
      driver.releaseConnects.countDown();
      writer.shutdownNow();
      DriverManager.deregisterDriver(driver);
    }
  }

  record ClosedDuringLogin(String failure, boolean connectionClosed) {}

  @Test
  void aConnectionArrivingAfterCloseIsClosedNotStored() throws Exception {
    Connection connection = scriptedConnection(() -> new int[] {1}, () -> {});
    ScriptedDriver driver =
        new ScriptedDriver("jdbc:fleak-scripted:closed-during-login", connection);
    driver.holdConnects();
    DriverManager.registerDriver(driver);
    ExecutorService writer = Executors.newSingleThreadExecutor();
    try {
      JdbcSinkFlusher flusher = flusher(driver.url, JdbcSinkFlusher.DESTINATION_TIMEOUT);
      Future<String> write = writer.submit(() -> write(flusher, row("1")));
      assertTrue(driver.connecting.await(10, TimeUnit.SECONDS), "the login never started");
      flusher.close();
      driver.releaseConnects.countDown();
      String failure = write.get(LIMIT.toSeconds(), TimeUnit.SECONDS);

      assertEquals(
          new ClosedDuringLogin("SQLException: The JDBC sink is closed", true),
          new ClosedDuringLogin(failure, closedWithin(connection, Duration.ofSeconds(10))));
    } finally {
      driver.releaseConnects.countDown();
      writer.shutdownNow();
      DriverManager.deregisterDriver(driver);
    }
  }

  @Test
  void aLoginAbandonedAfterTheConnectionArrivedClosesIt() throws Exception {
    Connection connection = mock(Connection.class);
    CompletableFuture<Connection> login = CompletableFuture.completedFuture(connection);

    JdbcSinkFlusher.abandonLogin(login, new InterruptedException());

    verify(connection).close();
  }

  private static boolean closedWithin(Connection connection, Duration wait) throws Exception {
    try {
      verify(connection, timeout(wait.toMillis())).close();
      return true;
    } catch (AssertionError notClosed) {
      return false;
    }
  }

  /** Starts termination with a deadline {@link #TIMEOUT} away and waits for the write to end. */
  private static InFlight terminateWhileInFlight(JdbcSinkFlusher flusher, Future<String> write)
      throws Exception {
    long started = System.nanoTime();
    flusher.prepareForTermination(Instant.now().plus(TIMEOUT));
    String failure;
    try {
      failure = write.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
    } catch (TimeoutException e) {
      failure = "still running";
    }
    return new InFlight(
        failure, Duration.ofNanos(System.nanoTime() - started).compareTo(TIMEOUT.plus(SLACK)) < 0);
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

  private static String silentPostgresUrl(ServerSocket silentServer, String extraParameters) {
    return "jdbc:postgresql://127.0.0.1:"
        + silentServer.getLocalPort()
        + "/db?sslmode=disable&gssEncMode=disable"
        + extraParameters;
  }

  record ErrorUnwound(String failure, int deadlinesQueued) {}

  @Test
  void anErrorThrownDuringAWriteLeavesNoDeadlineQueued() throws Exception {
    ScriptedDriver driver =
        new ScriptedDriver(
            "jdbc:fleak-scripted:error",
            scriptedConnection(
                () -> {
                  throw new AssertionError("driver bug");
                },
                () -> {}));
    DriverManager.registerDriver(driver);
    try {
      JdbcSinkFlusher flusher = terminatingFlusher(driver.url, TIMEOUT);
      String failure;
      try {
        write(flusher, row("1"));
        failure = "none";
      } catch (AssertionError e) {
        failure = e.getMessage();
      }

      assertEquals(
          new ErrorUnwound("driver bug", 0),
          new ErrorUnwound(failure, JdbcSinkFlusher.queuedDeadlines()));
    } finally {
      DriverManager.deregisterDriver(driver);
    }
  }

  record Reconnection(int connectionsOpened, boolean firstConnectionClosed) {}

  @Test
  void aConnectionThatCannotBeConfiguredIsClosedAndNotReused() throws Exception {
    Connection broken = brokenConnection();
    ScriptedDriver driver =
        new ScriptedDriver("jdbc:fleak-scripted:unconfigurable", broken, brokenConnection());
    DriverManager.registerDriver(driver);
    try {
      JdbcSinkFlusher flusher = flusher(driver.url, TIMEOUT);
      write(flusher, row("1"));
      write(flusher, row("1"));

      assertEquals(
          new Reconnection(2, true),
          new Reconnection(driver.opened.get(), calls(broken, "close") > 0));
    } finally {
      DriverManager.deregisterDriver(driver);
    }
  }

  private static void awaitUninterruptibly(CountDownLatch latch) {
    boolean interrupted = false;
    while (true) {
      try {
        latch.await();
        break;
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }
    if (interrupted) Thread.currentThread().interrupt();
  }

  private static int calls(Object mock, String method) {
    return (int)
        mockingDetails(mock).getInvocations().stream()
            .map(Invocation::getMethod)
            .filter(invoked -> invoked.getName().equals(method))
            .count();
  }

  private static Connection scriptedConnection(Callable<int[]> executeBatch, Runnable abort)
      throws SQLException {
    Connection connection = mock(Connection.class);
    PreparedStatement statement = mock(PreparedStatement.class);
    when(connection.prepareStatement(anyString())).thenReturn(statement);
    when(statement.executeBatch()).thenAnswer(invocation -> executeBatch.call());
    doAnswer(
            invocation -> {
              abort.run();
              return null;
            })
        .when(connection)
        .abort(any());
    return connection;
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

  private static JdbcSinkFlusher flusher(String jdbcUrl, Duration timeout) {
    return new JdbcSinkFlusher(
        jdbcUrl,
        POSTGRES.getUsername(),
        POSTGRES.getPassword(),
        "events",
        null,
        JdbcSinkDto.WriteMode.INSERT,
        List.of(),
        timeout);
  }

  private static JdbcSinkFlusher terminatingFlusher(String jdbcUrl, Duration timeout) {
    JdbcSinkFlusher flusher = flusher(jdbcUrl, timeout);
    flusher.prepareForTermination(Instant.now().plus(LIMIT));
    return flusher;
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

  /** Hands out the given connections for its URL, one per connect. */
  private static class ScriptedDriver implements Driver {
    final String url;
    final AtomicInteger opened = new AtomicInteger();
    final CountDownLatch connecting = new CountDownLatch(1);
    final CountDownLatch releaseConnects = new CountDownLatch(1);
    private final List<Connection> connections;
    private volatile boolean holdsConnects;

    ScriptedDriver(String url, Connection... connections) {
      this.url = url;
      this.connections = List.of(connections);
    }

    @Override
    public Connection connect(String url, Properties info) {
      if (!acceptsURL(url)) {
        return null;
      }
      if (holdsConnects) {
        connecting.countDown();
        awaitUninterruptibly(releaseConnects);
      }
      return connections.get(opened.getAndIncrement());
    }

    /** Makes each connect wait until {@link #releaseConnects} opens. */
    void holdConnects() {
      holdsConnects = true;
    }

    @Override
    public boolean acceptsURL(String url) {
      return this.url.equals(url);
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
