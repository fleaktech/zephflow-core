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
import java.util.ArrayList;
import java.util.List;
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

  private JdbcConnections() {}

  /** Connects as {@link DriverManager#getConnection(String, String, String)} does. */
  public static Connection open(String jdbcUrl, String username, String password)
      throws SQLException {
    JdbcDriverLoader.loadDriverForUrl(jdbcUrl);
    Properties properties = new Properties();
    if (username != null) {
      properties.setProperty("user", username);
    }
    if (password != null) {
      properties.setProperty("password", password);
    }
    if (!jdbcUrl.startsWith(POSTGRESQL_PREFIX)) {
      return DriverManager.getConnection(jdbcUrl, properties);
    }
    return DriverManager.getConnection(withoutPostgresSecrets(jdbcUrl, properties), properties);
  }

  /** Splits the query as PgJDBC does: at the first '?', then at every '&'. */
  private static String withoutPostgresSecrets(String jdbcUrl, Properties properties) {
    int queryStart = jdbcUrl.indexOf('?');
    if (queryStart < 0) {
      return jdbcUrl;
    }
    List<String> keptParameters = new ArrayList<>();
    for (String parameter : jdbcUrl.substring(queryStart + 1).split("&")) {
      int separator = parameter.indexOf('=');
      if (separator < 0
          || !POSTGRESQL_SECRET_PARAMETERS.contains(parameter.substring(0, separator))) {
        keptParameters.add(parameter);
        continue;
      }
      properties.setProperty(
          parameter.substring(0, separator), decode(parameter.substring(separator + 1)));
    }
    String query = keptParameters.isEmpty() ? "" : "?" + String.join("&", keptParameters);
    return jdbcUrl.substring(0, queryStart) + query;
  }

  private static String decode(String value) {
    try {
      return URLDecoder.decode(value, StandardCharsets.UTF_8);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("jdbcUrl has a password that is not URL-encoded");
    }
  }
}
