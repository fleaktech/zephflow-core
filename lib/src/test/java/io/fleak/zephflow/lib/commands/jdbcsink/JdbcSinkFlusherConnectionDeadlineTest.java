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

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Test;
import org.mockito.invocation.Invocation;

class JdbcSinkFlusherConnectionDeadlineTest extends JdbcSinkFlusherDeadlineTestSupport {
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

  @Test
  void aLoginAfterTerminationStartsEndsAtTheTerminationDeadline() throws Exception {
    try (ServerSocket silentServer = silentPostgresServer()) {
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

  @Test
  void aLoginInProgressWhenTerminationStartsEndsAtTheDeadline() throws Exception {
    try (ServerSocket silentServer = silentPostgresServer()) {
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
    try (ServerSocket silentServer = silentPostgresServer()) {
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

  private static ServerSocket silentPostgresServer() throws IOException {
    // Loopback only. These login deadline tests require a peer that never sends a reply.
    // nosemgrep: java.lang.security.audit.crypto.unencrypted-socket.unencrypted-socket
    return new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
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
}
