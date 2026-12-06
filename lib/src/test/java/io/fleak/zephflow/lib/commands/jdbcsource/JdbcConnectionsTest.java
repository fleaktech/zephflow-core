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

import static org.junit.jupiter.api.Assertions.*;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class JdbcConnectionsTest {

  private static final String PASSWORD = "p@ss w+rd&more";

  @Container
  static final PostgreSQLContainer<?> POSTGRES =
      new PostgreSQLContainer<>("postgres:16-alpine").withPassword(PASSWORD);

  private static String urlWithPassword() {
    return POSTGRES.getJdbcUrl()
        + "&user="
        + POSTGRES.getUsername()
        + "&password="
        + URLEncoder.encode(PASSWORD, StandardCharsets.UTF_8);
  }

  @Test
  void aPasswordInTheUrlStillConnects() throws SQLException {
    assertEquals(
        List.of(POSTGRES.getUsername()),
        List.of(currentUser(JdbcConnections.open(urlWithPassword(), null, null))));
  }

  @Test
  void aPasswordInTheUrlStillWinsOverThePasswordPassedIn() throws SQLException {
    assertEquals(
        List.of(POSTGRES.getUsername(), POSTGRES.getUsername()),
        List.of(
            currentUser(
                DriverManager.getConnection(urlWithPassword(), POSTGRES.getUsername(), "wrong")),
            currentUser(JdbcConnections.open(urlWithPassword(), POSTGRES.getUsername(), "wrong"))));
  }

  @Test
  void thePasswordPassedInConnectsWhenTheUrlHasNone() throws SQLException {
    assertEquals(
        List.of(POSTGRES.getUsername()),
        List.of(
            currentUser(
                JdbcConnections.open(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), PASSWORD))));
  }

  interface Opener {
    Connection open() throws SQLException;
  }

  static Stream<Arguments> urlsAndCredentials() {
    String base = POSTGRES.getJdbcUrl() + "&user=" + POSTGRES.getUsername();
    String encoded = URLEncoder.encode(PASSWORD, StandardCharsets.UTF_8);
    return Stream.of(
        Arguments.of(base + "&password&password=" + encoded, null, null),
        Arguments.of(base + "&password=" + encoded + "&password", null, null),
        Arguments.of(base + "&password=%zz", null, null),
        Arguments.of(base, null, PASSWORD),
        Arguments.of(base, POSTGRES.getUsername(), PASSWORD),
        Arguments.of(base + "&password=" + encoded, POSTGRES.getUsername(), "wrong"),
        Arguments.of(base + "&password=" + encoded + " ", null, null),
        Arguments.of(" " + base + "&password=" + encoded, null, null));
  }

  @ParameterizedTest
  @MethodSource("urlsAndCredentials")
  void connectsOrFailsAsTheDriverManagerCallsBeforeDid(
      String jdbcUrl, String username, String password) {
    Opener before =
        username == null
            ? () -> DriverManager.getConnection(jdbcUrl)
            : () -> DriverManager.getConnection(jdbcUrl, username, password);

    assertEquals(outcome(before), outcome(() -> JdbcConnections.open(jdbcUrl, username, password)));
  }

  private static String outcome(Opener opener) {
    try {
      return "connected as " + currentUser(opener.open());
    } catch (SQLException e) {
      return "failed with " + e.getSQLState();
    }
  }

  private static String currentUser(Connection connection) throws SQLException {
    try (connection;
        Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery("SELECT current_user")) {
      resultSet.next();
      return resultSet.getString(1);
    }
  }
}
