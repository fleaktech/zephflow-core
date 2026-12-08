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
import java.util.regex.Matcher;
import java.util.regex.Pattern;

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
   * any case, the others only exactly; Connector/J percent-decodes them first, and also reads them
   * from its host specs. The read timeouts also bound every later read, so they are cleared once
   * the login is done.
   *
   * <p>Known limit: a MySQL load-balanced or failover connection that later switches host logs in
   * there with the login read timeout still set.
   */
  private static final List<LoginTimeoutProperty> LOGIN_TIMEOUT_PROPERTIES =
      List.of(
          new LoginTimeoutProperty(
              List.of(POSTGRESQL_PREFIX), "loginTimeout", UrlNames.EXACT, true, false),
          new LoginTimeoutProperty(
              MYSQL_PREFIXES, "connectTimeout", UrlNames.PERCENT_DECODED, false, false),
          new LoginTimeoutProperty(
              MYSQL_PREFIXES, "socketTimeout", UrlNames.PERCENT_DECODED, false, true),
          new LoginTimeoutProperty(
              List.of("jdbc:mariadb:"), "connectTimeout", UrlNames.ANY_CASE, false, false),
          new LoginTimeoutProperty(
              List.of("jdbc:mariadb:"), "socketTimeout", UrlNames.ANY_CASE, false, true),
          new LoginTimeoutProperty(
              List.of("jdbc:oracle:"), "oracle.jdbc.ReadTimeout", UrlNames.EXACT, false, true));

  /** How a driver matches the parameter names in a URL against its property names. */
  private enum UrlNames {
    EXACT,
    ANY_CASE,
    PERCENT_DECODED
  }

  private record LoginTimeoutProperty(
      List<String> urlPrefixes,
      String name,
      UrlNames urlNames,
      boolean inSeconds,
      boolean boundsLaterReads) {

    boolean appliesTo(String jdbcUrl, List<String> urlParameterNames) {
      return urlPrefixes.stream().anyMatch(jdbcUrl::startsWith)
          && urlParameterNames.stream().noneMatch(this::isNamed);
    }

    private boolean isNamed(String parameterName) {
      return switch (urlNames) {
        case EXACT -> name.equals(parameterName);
        case ANY_CASE -> name.equalsIgnoreCase(parameterName);
        case PERCENT_DECODED -> name.equals(decode(parameterName).orElse(parameterName));
      };
    }

    /** At least one of the driver's units, as zero means no timeout to every driver. */
    String value(Duration timeout) {
      long millis = Math.max(1, timeout.toMillis());
      return String.valueOf(inSeconds ? (millis + 999) / 1000 : millis);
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
    List<LoginTimeoutProperty> added = loginTimeoutProperties(jdbcUrl);
    Properties properties = credentials(username, password);
    added.forEach(
        property -> properties.setProperty(property.name(), property.value(loginTimeout)));
    Connection connection = open(jdbcUrl, properties);
    if (added.stream().noneMatch(LoginTimeoutProperty::boundsLaterReads)) {
      return connection;
    }
    try {
      connection.setNetworkTimeout(Runnable::run, 0);
    } catch (SQLException | RuntimeException e) {
      try {
        connection.close();
      } catch (SQLException closeFailure) {
        e.addSuppressed(closeFailure);
      }
      throw e;
    }
    return connection;
  }

  /** The driver properties that bound the login, leaving out those the URL sets itself. */
  static Map<String, String> loginTimeouts(String jdbcUrl, Duration loginTimeout) {
    Map<String, String> timeouts = new HashMap<>();
    for (LoginTimeoutProperty property : loginTimeoutProperties(jdbcUrl)) {
      timeouts.put(property.name(), property.value(loginTimeout));
    }
    return timeouts;
  }

  private static List<LoginTimeoutProperty> loginTimeoutProperties(String jdbcUrl) {
    List<String> urlParameterNames = urlParameterNames(jdbcUrl);
    return LOGIN_TIMEOUT_PROPERTIES.stream()
        .filter(property -> property.appliesTo(jdbcUrl, urlParameterNames))
        .toList();
  }

  private static final Pattern HOST_PROPERTY_NAME = Pattern.compile("[(,]\\s*([^=(),\\s]+)\\s*=");

  /** The names of the query parameters and, for MySQL, of the properties in its host specs. */
  private static List<String> urlParameterNames(String jdbcUrl) {
    List<String> names = new ArrayList<>(queryParameterNames(jdbcUrl));
    if (MYSQL_PREFIXES.stream().anyMatch(jdbcUrl::startsWith)) {
      names.addAll(hostPropertyNames(jdbcUrl));
    }
    return names;
  }

  /**
   * The property names in Connector/J host specs, as in {@code address=(host=h)(socketTimeout=5)}
   * or {@code (host=h,socketTimeout=5)}: between the '//' and the first '/' or '?' outside
   * parentheses.
   */
  private static List<String> hostPropertyNames(String jdbcUrl) {
    int hostsStart = jdbcUrl.indexOf("//");
    if (hostsStart < 0) {
      return List.of();
    }
    int depth = 0;
    int hostsEnd = hostsStart + 2;
    for (; hostsEnd < jdbcUrl.length(); hostsEnd++) {
      char character = jdbcUrl.charAt(hostsEnd);
      if (character == '(') {
        depth++;
      } else if (character == ')') {
        depth--;
      } else if (depth == 0 && (character == '/' || character == '?')) {
        break;
      }
    }
    Matcher names = HOST_PROPERTY_NAME.matcher(jdbcUrl.substring(hostsStart + 2, hostsEnd));
    List<String> found = new ArrayList<>();
    while (names.find()) {
      found.add(names.group(1));
    }
    return found;
  }

  /** The names of the query parameters: after the first '?', split at every '&'. */
  private static List<String> queryParameterNames(String jdbcUrl) {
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
