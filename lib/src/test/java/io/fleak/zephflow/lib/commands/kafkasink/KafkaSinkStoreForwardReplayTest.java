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
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.commands.sink.SinkExecutionContext;
import io.fleak.zephflow.lib.serdes.encode.EncodeTestSupport;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KafkaSinkStoreForwardReplayTest {

  private static final String TOPIC = "replay-topic";
  private static final List<RecordFleakData> EVENTS =
      List.of(
          (RecordFleakData) FleakData.wrap(Map.of("num", 1)),
          (RecordFleakData) FleakData.wrap(Map.of("num", 2)));

  @TempDir Path storeDir;
  private KafkaProducer<byte[], byte[]> producer;
  private final List<String> delivered = new CopyOnWriteArrayList<>();
  private final AtomicLong sinkErrors = new AtomicLong();

  @BeforeEach
  @SuppressWarnings("unchecked")
  void setUp() {
    producer = mock(KafkaProducer.class);
    when(producer.partitionsFor(TOPIC))
        .thenThrow(new TimeoutException("broker down"))
        .thenReturn(List.of(new PartitionInfo(TOPIC, 0, null, null, null)));
  }

  @Test
  void aRecordTheBrokerRejectsOnReplayIsCountedAsASinkError() throws Exception {
    sendsInOrder(delivers(), rejects(new RecordTooLargeException("too large")));
    KafkaSinkCommand command = storeAndForwardCommand();

    command.writeToSink(EVENTS, "user", command.getExecutionContext());

    awaitDrained(command);
    assertEquals(new Replay(List.of("{\"num\":1}"), 1), new Replay(delivered, sinkErrors.get()));
    command.terminate();
  }

  @Test
  void aRecordTheBrokerCannotTakeOnReplayStaysStoredUntilDelivered() throws Exception {
    sendsInOrder(
        delivers(),
        rejects(new TopicAuthorizationException("not authorized")),
        delivers(),
        delivers());
    KafkaSinkCommand command = storeAndForwardCommand();

    command.writeToSink(EVENTS, "user", command.getExecutionContext());

    awaitDrained(command);
    assertEquals(
        new Replay(List.of("{\"num\":1}", "{\"num\":1}", "{\"num\":2}"), 0),
        new Replay(delivered, sinkErrors.get()));
    command.terminate();
  }

  private record Replay(List<String> delivered, long sinkErrors) {}

  private record Send(Exception failure) {}

  private static Send delivers() {
    return new Send(null);
  }

  private static Send rejects(Exception failure) {
    return new Send(failure);
  }

  @SuppressWarnings("unchecked")
  private void sendsInOrder(Send... sends) {
    List<Send> script = new CopyOnWriteArrayList<>(List.of(sends));
    when(producer.send(any(ProducerRecord.class)))
        .thenAnswer(
            invocation -> {
              ProducerRecord<byte[], byte[]> record = invocation.getArgument(0);
              Send send = script.isEmpty() ? delivers() : script.removeFirst();
              if (send.failure() != null) {
                return CompletableFuture.failedFuture(send.failure());
              }
              delivered.add(new String(record.value(), StandardCharsets.UTF_8));
              return CompletableFuture.completedFuture(mock(RecordMetadata.class));
            });
  }

  private KafkaSinkCommand storeAndForwardCommand() {
    KafkaSinkDto.Config config =
        KafkaSinkDto.Config.builder()
            .topic(TOPIC)
            .broker("localhost:9092")
            .encoding(EncodeTestSupport.format("{\"type\":\"json\",\"mode\":\"object\"}"))
            .storeAndForwardEnabled(true)
            .localStorePath(storeDir.toString())
            .forwardRetryIntervalMillis(50)
            .build();
    KafkaProducerClientFactory producerClientFactory =
        new KafkaProducerClientFactory() {
          @Override
          KafkaProducer<byte[], byte[]> createKafkaProducer(Properties producerProperties) {
            return producer;
          }
        };
    KafkaSinkCommand command =
        (KafkaSinkCommand)
            new KafkaSinkCommandFactory(producerClientFactory)
                .createCommand("replay_node", TestUtils.JOB_CONTEXT);
    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));
    command.initialize(
        new MetricClientProvider.NoopMetricClientProvider() {
          @Override
          public FleakCounter counter(String name, Map<String, String> tags) {
            return "sink_error_count".equals(name) ? new Counting() : super.counter(name, tags);
          }
        });
    return command;
  }

  private void awaitDrained(KafkaSinkCommand command) throws InterruptedException {
    var context = (SinkExecutionContext<?>) command.getExecutionContext();
    await(() -> !context.storeForward().isBuffering());
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + java.time.Duration.ofSeconds(10).toNanos();
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      Thread.sleep(20);
    }
    fail("condition not met within timeout");
  }

  private final class Counting implements FleakCounter {
    @Override
    public void increase(Map<String, String> additionalTags) {
      sinkErrors.incrementAndGet();
    }

    @Override
    public void increase(long n, Map<String, String> additionalTags) {
      sinkErrors.addAndGet(n);
    }
  }
}
