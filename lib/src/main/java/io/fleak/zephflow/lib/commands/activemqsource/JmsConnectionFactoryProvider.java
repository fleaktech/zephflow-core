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
package io.fleak.zephflow.lib.commands.activemqsource;

import static io.fleak.zephflow.lib.utils.SecurityUtils.withoutUserInfo;
import static org.apache.activemq.artemis.core.remoting.impl.netty.TransportConstants.KEYSTORE_PASSWORD_PROP_NAME;
import static org.apache.activemq.artemis.core.remoting.impl.netty.TransportConstants.SOCKS_PASSWORD_PROP_NAME;
import static org.apache.activemq.artemis.core.remoting.impl.netty.TransportConstants.TRUSTSTORE_PASSWORD_PROP_NAME;

import jakarta.jms.ConnectionFactory;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.artemis.api.core.TransportConfiguration;

/**
 * Builds the connection factory from a broker URL whose credentials the client libraries never see,
 * because they log the URL they are given.
 *
 * <p>Classic takes credentials only from the {@code jms.userName} and {@code jms.password} options,
 * which it removes before logging, and ignores user info, so user info is dropped. Artemis takes
 * {@code user}, {@code password} and the TLS and SOCKS passwords from the query; they move to the
 * factory and its connectors. A credential from {@code credentialId} still wins over the URL, since
 * it is passed when the connection is created.
 */
public class JmsConnectionFactoryProvider {

  private static final Pattern QUERY_SEPARATOR = Pattern.compile("[&;]");
  private static final String ARTEMIS_USER = "user";
  private static final String ARTEMIS_PASSWORD = "password";
  private static final Set<String> ARTEMIS_CONNECTOR_PASSWORDS =
      Set.of(KEYSTORE_PASSWORD_PROP_NAME, TRUSTSTORE_PASSWORD_PROP_NAME, SOCKS_PASSWORD_PROP_NAME);

  public ConnectionFactory createConnectionFactory(ActiveMqSourceDto.Config config) {
    try {
      return switch (config.getBrokerType()) {
        case CLASSIC -> createClassicConnectionFactory(config);
        case ARTEMIS -> createArtemisConnectionFactory(config);
      };
    } catch (RuntimeException e) {
      throw new IllegalArgumentException("brokerUrl is not a valid ActiveMQ broker URL");
    }
  }

  private ConnectionFactory createClassicConnectionFactory(ActiveMqSourceDto.Config config) {
    return new ActiveMQConnectionFactory(withoutUserInfo(config.getBrokerUrl()));
  }

  // FQN required: Artemis shares the same class name as Classic
  private ConnectionFactory createArtemisConnectionFactory(ActiveMqSourceDto.Config config) {
    Map<String, String> secrets = new HashMap<>();
    String address = withoutArtemisSecrets(withoutUserInfo(config.getBrokerUrl()), secrets);
    org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory factory =
        new org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory(address);
    if (secrets.containsKey(ARTEMIS_USER)) {
      factory.setUser(secrets.get(ARTEMIS_USER));
    }
    if (secrets.containsKey(ARTEMIS_PASSWORD)) {
      factory.setPassword(secrets.get(ARTEMIS_PASSWORD));
    }
    for (TransportConfiguration connector :
        factory.getServerLocator().getStaticTransportConfigurations()) {
      for (String name : ARTEMIS_CONNECTOR_PASSWORDS) {
        if (secrets.containsKey(name)) {
          connector.getParams().putIfAbsent(name, secrets.get(name));
        }
      }
    }
    return factory;
  }

  /**
   * Removes the secret parameters from the query that applies to every address, decoding them as
   * Artemis does, into {@code secrets}.
   */
  private static String withoutArtemisSecrets(String brokerUrl, Map<String, String> secrets) {
    int fragmentStart = brokerUrl.indexOf('#');
    String address = fragmentStart < 0 ? brokerUrl : brokerUrl.substring(0, fragmentStart);
    String fragment = fragmentStart < 0 ? "" : brokerUrl.substring(fragmentStart);
    int queryStart = address.lastIndexOf('?');
    if (queryStart < 0 || address.indexOf(')', queryStart) >= 0) {
      return brokerUrl;
    }
    List<String> keptParameters = new ArrayList<>();
    for (String parameter : QUERY_SEPARATOR.split(address.substring(queryStart + 1))) {
      String name = URLDecoder.decode(parameter.split("=", 2)[0], StandardCharsets.UTF_8);
      if (!isArtemisSecret(name) || !parameter.contains("=")) {
        keptParameters.add(parameter);
        continue;
      }
      secrets.put(name, decodeArtemisValue(parameter.substring(parameter.indexOf('=') + 1)));
    }
    String query = keptParameters.isEmpty() ? "" : "?" + String.join("&", keptParameters);
    return address.substring(0, queryStart) + query + fragment;
  }

  private static boolean isArtemisSecret(String name) {
    return name.equals(ARTEMIS_USER)
        || name.equals(ARTEMIS_PASSWORD)
        || ARTEMIS_CONNECTOR_PASSWORDS.contains(name);
  }

  /** Artemis reads the query through {@link URI#getQuery()} and then URL-decodes it again. */
  private static String decodeArtemisValue(String rawValue) {
    String uriDecoded = URI.create("artemis://host?" + rawValue).getQuery();
    return URLDecoder.decode(uriDecoded, StandardCharsets.UTF_8);
  }
}
