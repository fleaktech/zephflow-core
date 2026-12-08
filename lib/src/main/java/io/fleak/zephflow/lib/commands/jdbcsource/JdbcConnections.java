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
import java.util.List;
import java.util.Locale;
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

  /**
   * Driver properties that bound a login to a server that accepts the connection but never answers
   * it: PgJDBC, MySQL Connector/J, MariaDB Connector/J and Oracle's thin driver wait for the
   * server's answer without a read timeout by default, and Oracle's CONNECT_TIMEOUT does not end
   * that wait. SQL Server already bounds its login at 15 s.
   */
  private static final List<LoginTimeoutProperty> LOGIN_TIMEOUT_PROPERTIES =
      List.of(
          new LoginTimeoutProperty(POSTGRESQL_PREFIX, "loginTimeout", "logintimeout", true),
          new LoginTimeoutProperty("jdbc:mysql:", "connectTimeout", "connecttimeout", false),
          new LoginTimeoutProperty("jdbc:mysql:", "socketTimeout", "sockettimeout", false),
          new LoginTimeoutProperty("jdbc:mariadb:", "connectTimeout", "connecttimeout", false),
          new LoginTimeoutProperty("jdbc:mariadb:", "socketTimeout", "sockettimeout", false),
          new LoginTimeoutProperty(
              "jdbc:oracle:", "oracle.jdbc.ReadTimeout", "readtimeout", false));

  /**
   * A timeout property of the drivers whose URLs start with {@code urlPrefix}; a URL that mentions
   * {@code urlMarker}, in any case, sets it itself.
   */
  private record LoginTimeoutProperty(
      String urlPrefix, String name, String urlMarker, boolean inSeconds) {

    boolean appliesTo(String jdbcUrl) {
      return jdbcUrl.startsWith(urlPrefix) && !jdbcUrl.toLowerCase(Locale.ROOT).contains(urlMarker);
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
    for (LoginTimeoutProperty property : LOGIN_TIMEOUT_PROPERTIES) {
      if (property.appliesTo(jdbcUrl)) {
        properties.setProperty(property.name(), property.value(loginTimeout));
      }
    }
    return open(jdbcUrl, properties);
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
