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
package io.fleak.zephflow.runner;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.KafkaContainer;

class KafkaSinkCrashTest extends SinkCrashTestSupport {

  private static final TopicPartition OUTPUT = new TopicPartition("crash_output", 0);

  private final KafkaContainer destination = new KafkaContainer("apache/kafka-native:3.8.0");

  @BeforeEach
  void startDestination() throws Exception {
    destination.start();
    try (AdminClient admin =
        AdminClient.create(Map.of("bootstrap.servers", destination.getBootstrapServers()))) {
      admin
          .createTopics(List.of(new NewTopic(OUTPUT.topic(), 1, (short) 1)))
          .all()
          .get(30, TimeUnit.SECONDS);
    }
  }

  @AfterEach
  void stopDestination() {
    destination.stop();
  }

  /**
   * The broker stops answering after the first record. One more can be on its way to it; the
   * producer holds the others.
   */
  @Test
  void recordsHeldByAKilledWorkerAreDeliveredAfterARestart() throws Exception {
    Process worker = startSinkWorker();
    produce(0, 1);
    await(worker, "the first record committed", () -> committed() == 1);

    var docker = DockerClientFactory.instance().client();
    docker.pauseContainerCmd(destination.getContainerId()).exec();
    produce(1, RECORDS);
    crashWithRecordsHeld(
        worker, 1, 2, () -> docker.unpauseContainerCmd(destination.getContainerId()).exec());

    awaitEveryRecordDelivered(startSinkWorker());
  }

  private Process startSinkWorker() throws Exception {
    return startWorker(
        "kafkasink",
        Map.of(
            "broker",
            destination.getBootstrapServers(),
            "topic",
            OUTPUT.topic(),
            "encoding",
            Map.of("format", Map.of("type", "json", "mode", "object")),
            "properties",
            Map.of("batch.size", "0", "max.in.flight.requests.per.connection", "1")),
        Map.of());
  }

  @Override
  List<String> delivered() {
    List<String> ids = new ArrayList<>();
    try (KafkaConsumer<String, String> consumer =
        new KafkaConsumer<>(
            Map.of("bootstrap.servers", destination.getBootstrapServers()),
            new StringDeserializer(),
            new StringDeserializer())) {
      consumer.assign(List.of(OUTPUT));
      consumer.seekToBeginning(List.of(OUTPUT));
      long end = consumer.endOffsets(List.of(OUTPUT)).get(OUTPUT);
      while (consumer.position(OUTPUT) < end) {
        consumer
            .poll(Duration.ofMillis(200))
            .forEach(record -> ids.addAll(FakeDestination.idsIn(record.value())));
      }
    }
    return ids;
  }
}
