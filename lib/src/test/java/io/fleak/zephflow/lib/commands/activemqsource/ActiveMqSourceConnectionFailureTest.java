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

import static io.fleak.zephflow.lib.TestUtils.causeChainMessages;
import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import java.util.List;
import org.junit.jupiter.api.Test;

class ActiveMqSourceConnectionFailureTest {

  @Test
  void aRefusedConnectionKeepsTheBrokerUrlOutOfTheMessage() {
    ActiveMqSourceCommand command =
        new ActiveMqSourceCommandFactory().createCommand("my_node", TestUtils.JOB_CONTEXT);
    ActiveMqSourceDto.Config config =
        ActiveMqSourceDto.Config.builder()
            .brokerUrl("tcp://127.0.0.1:1/s3cr3t-sentinel")
            .brokerType(ActiveMqSourceDto.BrokerType.CLASSIC)
            .destination("orders")
            .decoding(Decodings.uncompressed(Decodings.JSON_OBJECT))
            .build();
    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));

    RuntimeException failure =
        assertThrows(
            RuntimeException.class,
            () -> command.initialize(new MetricClientProvider.NoopMetricClientProvider()));

    assertEquals(
        List.of(
            "Failed to create JMS fetcher",
            "Connecting to the ActiveMQ broker at brokerUrl failed (java.net.ConnectException)"),
        causeChainMessages(failure));
  }
}
