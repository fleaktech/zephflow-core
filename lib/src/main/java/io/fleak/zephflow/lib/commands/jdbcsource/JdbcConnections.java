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

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;

/**
 * Opens JDBC connections without handing a driver a URL that holds a password.
 *
 * <p>PgJDBC logs the URL it is given, so its {@code password} and {@code sslpassword} parameters
 * move from the URL into the connection properties. PgJDBC lets the URL win over the properties, so
 * a password in the URL still wins over the one passed in, as it did before.
 */
public final class JdbcConnections {

  private static final String POSTGRESQL_PREFIX = "jdbc:postgresql:";
  private static final Set<String> POSTGRESQL_SECRET_PARAMETERS = Set.of("password", "sslpassword");

  private static final List<String> MYSQL_PREFIXES = List.of("jdbc:mysql:", "jdbc:mysql+srv:");

  /**
   * Driver properties that bound a login to a server that accepts the connection but never answers
   * it: PgJDBC, MySQL Connector/J, MariaDB Connector/J and Oracle's thin driver wait for the
   * server's answer without a read timeout by default, and Oracle's CONNECT_TIMEOUT does not end
   * that wait. SQL Server already bounds its login at 15 s. MariaDB matches URL parameter names in
   * any case, the others only exactly.
   */
  private static final List<LoginTimeoutProperty> LOGIN_TIMEOUT_PROPERTIES =
      List.of(
          new LoginTimeoutProperty(List.of(POSTGRESQL_PREFIX), "loginTimeout", true, true),
          new LoginTimeoutProperty(MYSQL_PREFIXES, "connectTimeout", true, false),
          new LoginTimeoutProperty(MYSQL_PREFIXES, "socketTimeout", true, false),
          new LoginTimeoutProperty(List.of("jdbc:mariadb:"), "connectTimeout", false, false),
          new LoginTimeoutProperty(List.of("jdbc:mariadb:"), "socketTimeout", false, false),
          new LoginTimeoutProperty(
              List.of("jdbc:oracle:"), "oracle.jdbc.ReadTimeout", true, false));

  private record LoginTimeoutProperty(
      List<String> urlPrefixes, String name, boolean caseSensitive, boolean inSeconds) {

    boolean appliesTo(String jdbcUrl, List<String> urlParameterNames) {
      return urlPrefixes.stream().anyMatch(jdbcUrl::startsWith)
          && urlParameterNames.stream().noneMatch(this::isNamed);
    }

    private boolean isNamed(String parameterName) {
      return caseSensitive ? name.equals(parameterName) : name.equalsIgnoreCase(parameterName);
    }

    String value(Duration timeout) {
      return String.valueOf(inSeconds ? timeout.toSeconds() : timeout.toMillis());
    }
  }

  private JdbcConnections() {}

  /**
   * Connects as {@link DriverManager#getConnection(String, String, String)} does, or, without a
   * username, as {@link DriverManager#getConnection(String)} does, ignoring the password.
   */
  public static Connection open(String jdbcUrl, String username, String password)
      throws SQLException {
    return open(jdbcUrl, credentials(username, password));
  }

  /**
   * As {@link #open(String, String, String)}, but a PostgreSQL, MySQL, MariaDB or Oracle server
   * that does not complete the login within {@code loginTimeout} fails the connection. A timeout
   * the URL sets wins.
   */
  public static Connection open(
      String jdbcUrl, String username, String password, Duration loginTimeout) throws SQLException {
    Properties properties = credentials(username, password);
    properties.putAll(loginTimeouts(jdbcUrl, loginTimeout));
    return open(jdbcUrl, properties);
  }

  /** The driver properties that bound the login, leaving out those the URL sets itself. */
  static Map<String, String> loginTimeouts(String jdbcUrl, Duration loginTimeout) {
    List<String> urlParameterNames = urlParameterNames(jdbcUrl);
    Map<String, String> timeouts = new HashMap<>();
    for (LoginTimeoutProperty property : LOGIN_TIMEOUT_PROPERTIES) {
      if (property.appliesTo(jdbcUrl, urlParameterNames)) {
        timeouts.put(property.name(), property.value(loginTimeout));
      }
    }
    return timeouts;
  }

  /** The names of the query parameters: after the first '?', split at every '&'. */
  private static List<String> urlParameterNames(String jdbcUrl) {
    int queryStart = jdbcUrl.indexOf('?');
    if (queryStart < 0) {
      return List.of();
    }
    return Arrays.stream(jdbcUrl.substring(queryStart + 1).split("&"))
        .map(parameter -> parameter.split("=", 2)[0])
        .toList();
  }

  private static Properties credentials(String username, String password) {
    Properties properties = new Properties();
    if (username != null) {
      properties.setProperty("user", username);
      if (password != null) {
        properties.setProperty("password", password);
      }
    }
    return properties;
  }

  private static Connection open(String jdbcUrl, Properties properties) throws SQLException {
    JdbcDriverLoader.loadDriverForUrl(jdbcUrl);
    if (!jdbcUrl.startsWith(POSTGRESQL_PREFIX)) {
      return DriverManager.getConnection(jdbcUrl, properties);
    }
    return DriverManager.getConnection(withoutPostgresSecrets(jdbcUrl, properties), properties);
  }

  /**
   * Splits the query as PgJDBC does: at the first '?', then at every '&amp;', a parameter without a
   * value setting an empty one, the last of a name winning. A URL whose secret does not decode is
   * left for PgJDBC to refuse as before.
   */
  private static String withoutPostgresSecrets(String jdbcUrl, Properties properties) {
    int queryStart = jdbcUrl.indexOf('?');
    if (queryStart < 0) {
      return jdbcUrl;
    }
    Properties secrets = new Properties();
    List<String> keptParameters = new ArrayList<>();
    for (String parameter : jdbcUrl.substring(queryStart + 1).split("&")) {
      int separator = parameter.indexOf('=');
      String name = separator < 0 ? parameter : parameter.substring(0, separator);
      if (!POSTGRESQL_SECRET_PARAMETERS.contains(name)) {
        keptParameters.add(parameter);
        continue;
      }
      Optional<String> value =
          separator < 0 ? Optional.of("") : decode(parameter.substring(separator + 1));
      if (value.isEmpty()) {
        return jdbcUrl;
      }
      secrets.setProperty(name, value.get());
    }
    properties.putAll(secrets);
    String query = keptParameters.isEmpty() ? "" : "?" + String.join("&", keptParameters);
    return jdbcUrl.substring(0, queryStart) + query;
  }

  private static Optional<String> decode(String value) {
    try {
      return Optional.of(URLDecoder.decode(value, StandardCharsets.UTF_8));
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }
}
