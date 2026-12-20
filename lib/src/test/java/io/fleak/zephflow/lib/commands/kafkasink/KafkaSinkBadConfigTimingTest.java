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
package io.fleak.zephflow.lib.commands.kafkasink;

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.serdes.encode.EncodeTestSupport;
import java.io.Serializable;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * FLE-840: a test run against an unreachable / misconfigured Kafka broker must fail fast with a
 * real error, instead of blocking {@code max.block.ms} per event (~{@code N * 10s}, which trips the
 * API gateway timeout) and then silently reporting success.
 */
@Slf4j
class KafkaSinkBadConfigTimingTest {

  // Closed local port: connections are refused, metadata never resolves.
  private static final String UNREACHABLE_BROKER = "localhost:1";

  @Test
  void failedMetadataLookupClosesTheProducerAndReportsTheBrokerError() {
    KafkaProducerClientFactory factory = mock();
    KafkaProducer<byte[], byte[]> producer = mock();
    when(factory.createKafkaProducer(any())).thenReturn(producer);
    TimeoutException timeout = new TimeoutException("metadata unavailable");
    when(producer.partitionsFor("bolei_output")).thenThrow(timeout);

    KafkaSinkCommand command = badBroker(new KafkaSinkCommandFactory(factory));
    IllegalArgumentException error = assertBrokerError(command);
    assertSame(timeout, error.getCause());
    ArgumentCaptor<Properties> props = ArgumentCaptor.forClass(Properties.class);
    verify(factory).createKafkaProducer(props.capture());
    assertEquals("10000", props.getValue().getProperty(ProducerConfig.MAX_BLOCK_MS_CONFIG));
    verify(producer).partitionsFor("bolei_output");
    verify(producer).close(Duration.ZERO);
    verifyNoMoreInteractions(producer);
  }

  @Test
  @Tag("extendedRegression")
  void testRun_badBroker_failsFastWithRealError() {
    KafkaSinkCommand command = badBroker(new KafkaSinkCommandFactory());
    long start = System.nanoTime();
    IllegalArgumentException ex = assertBrokerError(command);
    long elapsedMs = Duration.ofNanos(System.nanoTime() - start).toMillis();
    log.info("FLE-840: failed in {} ms with: {}", elapsedMs, ex.getMessage());
    assertTrue(elapsedMs < 20_000, "expected fail-fast (<20s) but took " + elapsedMs + " ms");
  }

  private static KafkaSinkCommand badBroker(KafkaSinkCommandFactory factory) {
    Map<String, Serializable> testModeProps = new HashMap<>();
    testModeProps.put(JobContext.FLAG_TEST_MODE, true);
    JobContext jobContext = TestUtils.buildJobContext(testModeProps);

    KafkaSinkCommand command =
        (KafkaSinkCommand) factory.createCommand("bad_kafka_node", jobContext);

    KafkaSinkDto.Config config =
        KafkaSinkDto.Config.builder()
            .topic("bolei_output")
            .broker(UNREACHABLE_BROKER)
            .encoding(EncodeTestSupport.format("{\"type\":\"json\",\"mode\":\"object\"}"))
            .build();
    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));

    return command;
  }

  private static IllegalArgumentException assertBrokerError(KafkaSinkCommand command) {
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () -> command.initialize(new MetricClientProvider.NoopMetricClientProvider()));
    assertEquals(
        "Failed to reach Kafka broker for topic 'bolei_output'. Check the broker address,"
            + " credentials, and security/SASL settings.",
        ex.getMessage());
    return ex;
  }
}
