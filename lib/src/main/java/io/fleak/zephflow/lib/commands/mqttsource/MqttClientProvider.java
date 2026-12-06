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
package io.fleak.zephflow.lib.commands.mqttsource;

import static io.fleak.zephflow.lib.utils.SecurityUtils.withoutUserInfo;

import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.eclipse.paho.mqttv5.client.MqttClient;
import org.eclipse.paho.mqttv5.client.MqttConnectionOptions;
import org.eclipse.paho.mqttv5.client.MqttConnectionOptionsBuilder;
import org.eclipse.paho.mqttv5.client.internal.NetworkModuleService;
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence;
import org.eclipse.paho.mqttv5.common.MqttException;

public class MqttClientProvider {

  private static final Set<String> WEBSOCKET_SCHEMES = Set.of("ws", "wss");

  public MqttClient createClient(MqttSourceDto.Config config) throws MqttException {
    try {
      NetworkModuleService.validateURI(config.getBrokerUrl());
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("brokerUrl is not a valid MQTT broker URL");
    }
    return new MqttClient(
        withoutUserInfo(config.getBrokerUrl()), config.getClientId(), new MemoryPersistence());
  }

  public MqttConnectionOptions buildConnectionOptions(
      MqttSourceDto.Config config, UsernamePasswordCredential credential) {
    MqttConnectionOptionsBuilder optionsBuilder =
        new MqttConnectionOptionsBuilder()
            .cleanStart(config.isCleanStart())
            .automaticReconnect(config.isAutomaticReconnect());

    if (config.getSessionExpiryIntervalSeconds() != null) {
      optionsBuilder.sessionExpiryInterval(config.getSessionExpiryIntervalSeconds());
    }

    if (credential != null) {
      optionsBuilder.username(credential.getUsername());
      optionsBuilder.password(credential.getPassword().getBytes(StandardCharsets.UTF_8));
    }

    MqttConnectionOptions options = optionsBuilder.build();
    websocketAuthorization(config.getBrokerUrl())
        .ifPresent(
            authorization ->
                options.setCustomWebSocketHeaders(Map.of("Authorization", authorization)));
    return options;
  }

  /**
   * Paho sends a WebSocket URL's user info as HTTP Basic credentials on the upgrade request and
   * ignores it on other schemes. The client only gets the URL without user info, since it logs it,
   * so the header is built here as Paho builds it.
   */
  private static Optional<String> websocketAuthorization(String brokerUrl) {
    URI uri = URI.create(brokerUrl);
    if (uri.getUserInfo() == null || !WEBSOCKET_SCHEMES.contains(uri.getScheme().toLowerCase())) {
      return Optional.empty();
    }
    return Optional.of(
        "Basic "
            + Base64.getEncoder()
                .encodeToString(uri.getUserInfo().getBytes(StandardCharsets.UTF_8)));
  }
}
