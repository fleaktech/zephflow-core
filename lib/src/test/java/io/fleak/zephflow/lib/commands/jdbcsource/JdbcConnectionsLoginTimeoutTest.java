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
package io.fleak.zephflow.lib.commands.jdbcsource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * A server that accepts the connection but never answers the login fails it at the login timeout,
 * or at the timeout the user set in the URL, for every driver that sets none by default.
 */
class JdbcConnectionsLoginTimeoutTest {

  private static final Duration LOGIN_TIMEOUT = Duration.ofSeconds(2);
  private static final Duration LIMIT = Duration.ofSeconds(20);
  private static final Duration SLACK = Duration.ofSeconds(3);

  record Login(String failure, boolean failedAtTheTimeout) {}

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "jdbc:postgresql://127.0.0.1:%d/db?sslmode=disable&gssEncMode=disable | 2 | org.postgresql.util.PSQLException: Connection attempt timed out.",
        "jdbc:postgresql://127.0.0.1:%d/db?sslmode=disable&gssEncMode=disable&loginTimeout=5 | 5 | org.postgresql.util.PSQLException: Connection attempt timed out.",
        "jdbc:mysql://127.0.0.1:%d/db | 2 | SocketTimeoutException",
        "jdbc:mysql://127.0.0.1:%d/db?connectTimeout=5000&socketTimeout=5000 | 5 | SocketTimeoutException",
        "jdbc:mariadb://127.0.0.1:%d/db | 2 | SocketTimeoutException",
        "jdbc:mariadb://127.0.0.1:%d/db?connectTimeout=5000&socketTimeout=5000 | 5 | SocketTimeoutException",
        "jdbc:oracle:thin:@//127.0.0.1:%d/db | 2 | SocketTimeoutException",
        "jdbc:oracle:thin:@//127.0.0.1:%d/db?oracle.jdbc.ReadTimeout=5000 | 5 | SocketTimeoutException",
      })
  void aLoginTheServerNeverAnswersFailsAtTheTimeout(
      String urlTemplate, long expectedSeconds, String expectedFailure) throws IOException {
    try (ServerSocket silentServer = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      String jdbcUrl = urlTemplate.formatted(silentServer.getLocalPort());

      assertEquals(
          new Login(expectedFailure, true),
          assertTimeoutPreemptively(
              LIMIT, () -> login(jdbcUrl, Duration.ofSeconds(expectedSeconds))));
    }
  }

  private static Login login(String jdbcUrl, Duration expectedTimeout) {
    long started = System.nanoTime();
    try (Connection connection = JdbcConnections.open(jdbcUrl, "app", "app", LOGIN_TIMEOUT)) {
      return new Login("connected", false);
    } catch (SQLException e) {
      Duration waited = Duration.ofNanos(System.nanoTime() - started);
      return new Login(
          timeoutFailure(e),
          waited.compareTo(expectedTimeout) >= 0
              && waited.compareTo(expectedTimeout.plus(SLACK)) < 0);
    }
  }

  /** The socket timeout in the cause chain, else its first timeout message, else the chain. */
  private static String timeoutFailure(Throwable failure) {
    List<Throwable> chain = ExceptionUtils.getThrowableList(failure);
    if (chain.stream().anyMatch(SocketTimeoutException.class::isInstance)) {
      return "SocketTimeoutException";
    }
    return chain.stream()
        .filter(cause -> StringUtils.contains(cause.getMessage(), "timed out"))
        .findFirst()
        .orElse(failure)
        .toString();
  }
}
