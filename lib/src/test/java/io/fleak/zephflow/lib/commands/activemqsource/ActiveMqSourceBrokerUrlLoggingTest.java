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

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.utils.BoundedLogCapture;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class ActiveMqSourceBrokerUrlLoggingTest {

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "CLASSIC | tcp://user:s3cr3t-sentinel@127.0.0.1:1",
        "CLASSIC | tcp://us,er(x):s3cr3t-sentinel@127.0.0.1:1",
        "CLASSIC | failover://(tcp://user:s3cr3t-sentinel@127.0.0.1:1)?maxReconnectAttempts=1&initialReconnectDelay=1",
        "CLASSIC | failover:(tcp://user:s3cr3t-sentinel@127.0.0.1:1)?maxReconnectAttempts=1&initialReconnectDelay=1",
        "CLASSIC | failover:(tcp://127.0.0.1:1)?maxReconnectAttempts=1&initialReconnectDelay=1&jms.userName=user&jms.password=s3cr3t-sentinel",
        "CLASSIC | tcp://127.0.0.1:1?jms.userName=user&jms.password=s3cr3t-sentinel",
        "ARTEMIS | tcp://user:s3cr3t-sentinel@127.0.0.1:1",
        "ARTEMIS | tcp://127.0.0.1:1?user=user&password=s3cr3t-sentinel",
        "ARTEMIS | (tcp://127.0.0.1:1,tcp://127.0.0.1:2)?user=user;password=s3cr3t-sentinel",
        "ARTEMIS | tcp://127.0.0.1:1?sslEnabled=true&keyStorePassword=s3cr3t-sentinel&trustStorePassword=s3cr3t-sentinel",
      })
  void aFailedConnectionLogsNoBrokerCredentials(
      ActiveMqSourceDto.BrokerType brokerType, String brokerUrl) {
    ActiveMqSourceCommand command =
        new ActiveMqSourceCommandFactory().createCommand("my_node", TestUtils.JOB_CONTEXT);
    ActiveMqSourceDto.Config config =
        ActiveMqSourceDto.Config.builder()
            .brokerUrl(brokerUrl)
            .brokerType(brokerType)
            .destination("orders")
            .decoding(Decodings.uncompressed(Decodings.JSON_OBJECT))
            .build();
    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));

    try (BoundedLogCapture logs = BoundedLogCapture.everyLogger()) {
      assertThrows(
          RuntimeException.class,
          () -> command.initialize(new MetricClientProvider.NoopMetricClientProvider()));

      assertEquals(List.of(), logs.linesContaining("s3cr3t-sentinel"));
    }
  }
}
