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

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.utils.BoundedLogCapture;
import io.fleak.zephflow.lib.utils.JulLogCapture;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class MqttSourceBrokerUrlLoggingTest {

  @ParameterizedTest
  @ValueSource(
      strings = {
        "tcp://user:s3cr3t-sentinel@127.0.0.1:1",
        "ssl://user:s3cr3t-sentinel@127.0.0.1:1",
        "ws://user:s3cr3t-sentinel@127.0.0.1:1/mqtt",
        "wss://user:s3cr3t-sentinel@127.0.0.1:1/mqtt",
        "ws://us,er:s3cr3t-sentinel(x)@127.0.0.1:1/mqtt",
      })
  void aFailedConnectionLogsNoBrokerCredentials(String brokerUrl) {
    MqttSourceCommand command = command(brokerUrl);

    try (BoundedLogCapture logs = BoundedLogCapture.everyLogger();
        JulLogCapture julLogs = new JulLogCapture()) {
      assertThrows(
          RuntimeException.class,
          () -> command.initialize(new MetricClientProvider.NoopMetricClientProvider()));

      assertEquals(
          List.of(),
          Stream.concat(
                  logs.linesContaining("s3cr3t-sentinel").stream(),
                  julLogs.linesContaining("s3cr3t-sentinel").stream())
              .toList());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"user:s3cr3t-sentinel", "us,er:s3cr3t-sentinel(x)"})
  void websocketUserInfoStillReachesTheBrokerAsOneBasicAuthorization(String userInfo)
      throws Exception {
    try (ServerSocket broker = new ServerSocket(0)) {
      CompletableFuture<List<String>> handshake =
          CompletableFuture.supplyAsync(() -> readHandshakeAuthorization(broker));
      MqttSourceCommand command =
          command("ws://" + userInfo + "@127.0.0.1:" + broker.getLocalPort() + "/mqtt");

      assertThrows(
          RuntimeException.class,
          () -> command.initialize(new MetricClientProvider.NoopMetricClientProvider()));

      String expectedToken =
          Base64.getEncoder().encodeToString(userInfo.getBytes(StandardCharsets.UTF_8));
      assertEquals(
          List.of("Authorization: Basic " + expectedToken), handshake.get(10, TimeUnit.SECONDS));
    }
  }

  private static MqttSourceCommand command(String brokerUrl) {
    MqttSourceCommand command =
        new MqttSourceCommandFactory().createCommand("my_node", TestUtils.JOB_CONTEXT);
    MqttSourceDto.Config config =
        MqttSourceDto.Config.builder()
            .brokerUrl(brokerUrl)
            .topicFilter("sensors/#")
            .clientId("test-client")
            .decoding(Decodings.uncompressed(Decodings.JSON_OBJECT))
            .build();
    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));
    return command;
  }

  private static List<String> readHandshakeAuthorization(ServerSocket broker) {
    try (Socket client = broker.accept();
        BufferedReader reader =
            new BufferedReader(
                new InputStreamReader(client.getInputStream(), StandardCharsets.UTF_8))) {
      List<String> authorizationHeaders = new ArrayList<>();
      for (String line = reader.readLine();
          line != null && !line.isEmpty();
          line = reader.readLine()) {
        if (line.startsWith("Authorization:")) {
          authorizationHeaders.add(line);
        }
      }
      return authorizationHeaders;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
