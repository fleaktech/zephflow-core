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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import io.fleak.zephflow.api.DeliveryNotConfirmedException;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition.DagNode;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.ServerSocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Restarts the sink's broker while a Kafka source to kafkasink pipeline is running, the way a
 * broker restart looks in production, and checks that no record is lost: every record read from the
 * source topic reaches the sink topic, or the run fails without committing it.
 */
class KafkaSinkBrokerRestartTest {

  private static final String KAFKA_IMAGE = "apache/kafka-native:3.8.0";
  private static final String INPUT_TOPIC = "restart_input";
  private static final String OUTPUT_TOPIC = "restart_output";
  private static final int RECORDS_PER_TICK = 50;
  private static final Duration TICK = Duration.ofMillis(50);
  private static final Duration OUTAGE = Duration.ofSeconds(20);

  @TempDir Path dir;

  private KafkaContainer sourceBroker;
  private KafkaContainer sinkBroker;

  @BeforeEach
  void startBrokers() throws Exception {
    sourceBroker = new KafkaContainer(KAFKA_IMAGE);
    int sinkPort = freePort();
    // A fixed host port keeps the advertised address valid after the container restarts.
    sinkBroker =
        new KafkaContainer(KAFKA_IMAGE)
            .withCreateContainerCmdModifier(
                command ->
                    command
                        .getHostConfig()
                        .withPortBindings(
                            new PortBinding(
                                Ports.Binding.bindPort(sinkPort), new ExposedPort(9092))));
    sourceBroker.start();
    sinkBroker.start();
    createTopic(sourceBroker, INPUT_TOPIC, 1);
    createTopic(sinkBroker, OUTPUT_TOPIC, 3);
  }

  @AfterEach
  void stopBrokers() {
    sinkBroker.stop();
    sourceBroker.stop();
  }

  @ParameterizedTest
  @EnumSource
  void anOutageShorterThanTheDeliveryTimeoutPausesThePipelineAndLosesNoRecord(
      GeneratedCodeProbe.Mode mode) throws Exception {
    CompletableFuture<Void> run = startPipeline(mode, Map.of());
    Set<String> produced = new HashSet<>();
    try (KafkaProducer<String, String> producer = producer(sourceBroker)) {
      produceFor(producer, Duration.ofSeconds(5), produced);
      stopSinkBroker();
      produceFor(producer, OUTAGE, produced);
      startSinkBroker();
      produceFor(producer, Duration.ofSeconds(10), produced);
    }

    Set<String> delivered = consumeUntil(produced, run, Duration.ofSeconds(180));
    drain(run);

    assertFalse(run.isCompletedExceptionally(), "the pipeline failed: " + describe(run));
    assertNoneMissing(produced, delivered);
  }

  @ParameterizedTest
  @EnumSource
  void anOutageLongerThanTheDeliveryTimeoutFailsTheRunAndARetryDeliversEveryRecord(
      GeneratedCodeProbe.Mode mode) throws Exception {
    CompletableFuture<Void> firstRun =
        startPipeline(
            mode,
            Map.of("delivery.timeout.ms", "3000", "request.timeout.ms", "1000", "linger.ms", "10"));
    Set<String> produced = new HashSet<>();
    try (KafkaProducer<String, String> producer = producer(sourceBroker)) {
      produceFor(producer, Duration.ofSeconds(5), produced);
      stopSinkBroker();
      produceFor(producer, OUTAGE, produced);
    }

    Throwable failure =
        assertThrows(ExecutionException.class, () -> firstRun.get(60, TimeUnit.SECONDS));
    assertTrue(
        causedBy(failure, DeliveryNotConfirmedException.class),
        "the run failed for another reason: " + failure);

    // What Grid does with a failed task: run it again, from the last committed position.
    startSinkBroker();
    CompletableFuture<Void> retry = startPipeline(mode, Map.of());
    Set<String> delivered = consumeUntil(produced, retry, Duration.ofSeconds(180));
    drain(retry);

    assertFalse(retry.isCompletedExceptionally(), "retry failed: " + describe(retry));
    assertNoneMissing(produced, delivered);
  }

  private void stopSinkBroker() {
    // Stop and start the same container, so the broker keeps its topics and log.
    sinkBroker.getDockerClient().stopContainerCmd(sinkBroker.getContainerId()).exec();
  }

  private void startSinkBroker() {
    sinkBroker.getDockerClient().startContainerCmd(sinkBroker.getContainerId()).exec();
  }

  private void drain(CompletableFuture<Void> run) throws Exception {
    Files.writeString(controlFile(), "drain");
    try {
      run.get(60, TimeUnit.SECONDS);
    } finally {
      Files.delete(controlFile());
    }
  }

  private static void assertNoneMissing(Set<String> produced, Set<String> delivered) {
    Set<String> missing = new HashSet<>(produced);
    missing.removeAll(delivered);
    assertEquals(Set.of(), missing, missing.size() + " of " + produced.size() + " records lost");
  }

  private static boolean causedBy(Throwable failure, Class<? extends Throwable> type) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (type.isInstance(cause)) {
        return true;
      }
    }
    return false;
  }

  private CompletableFuture<Void> startPipeline(
      GeneratedCodeProbe.Mode mode, Map<String, String> sinkProperties) {
    return CompletableFuture.runAsync(() -> runPipeline(mode, sinkProperties));
  }

  private void runPipeline(GeneratedCodeProbe.Mode mode, Map<String, String> sinkProperties) {
    JobConfig jobConfig =
        JobConfig.builder()
            .dagDefinition(pipelineDefinition(sinkProperties))
            .jobId("broker_restart_job")
            .environment("test_env")
            .service("test_service")
            .build();
    try {
      var executor =
          DagExecutor.createDagExecutor(
              jobConfig,
              DagExecutor.loadCommands(),
              new MetricClientProvider.NoopMetricClientProvider());
      mode.execute(executor, null, controlFile(), true);
    } catch (Exception e) {
      throw new CompletionException(e);
    }
  }

  private AdjacencyListDagDefinition pipelineDefinition(Map<String, String> sinkProperties) {
    return AdjacencyListDagDefinition.builder()
        .jobContext(JobContext.builder().build())
        .dag(
            List.of(
                DagNode.builder()
                    .id("source")
                    .commandName("kafkasource")
                    .config(
                        Map.of(
                            "broker",
                            sourceBroker.getBootstrapServers(),
                            "topic",
                            INPUT_TOPIC,
                            "groupId",
                            "restart_group",
                            "decoding",
                            Map.of("format", Map.of("type", "json", "mode", "object"))))
                    .outputs(List.of("sink"))
                    .build(),
                DagNode.builder()
                    .id("sink")
                    .commandName("kafkasink")
                    .config(
                        Map.of(
                            "broker",
                            sinkBroker.getBootstrapServers(),
                            "topic",
                            OUTPUT_TOPIC,
                            "partitionKeyFieldExpressionStr",
                            "$.key",
                            "encoding",
                            Map.of("format", Map.of("type", "json", "mode", "object")),
                            "properties",
                            sinkProperties))
                    .outputs(List.of())
                    .build()))
        .build();
  }

  private Path controlFile() {
    return dir.resolve("control");
  }

  private static void produceFor(
      KafkaProducer<String, String> producer, Duration duration, Set<String> produced)
      throws Exception {
    long end = System.nanoTime() + duration.toNanos();
    while (System.nanoTime() < end) {
      for (int i = 0; i < RECORDS_PER_TICK; i++) {
        String key = "k" + produced.size();
        producer.send(new ProducerRecord<>(INPUT_TOPIC, key, "{\"key\":\"" + key + "\"}")).get();
        produced.add(key);
      }
      Thread.sleep(TICK.toMillis());
    }
  }

  /** Reads the sink topic until every produced key arrived, the run ended, or time ran out. */
  private Set<String> consumeUntil(
      Set<String> produced, CompletableFuture<Void> run, Duration timeout) {
    Set<String> delivered = new HashSet<>();
    try (KafkaConsumer<String, String> consumer =
        new KafkaConsumer<>(
            Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                sinkBroker.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG,
                "restart_verifier",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest"),
            new StringDeserializer(),
            new StringDeserializer())) {
      consumer.subscribe(List.of(OUTPUT_TOPIC));
      long end = System.nanoTime() + timeout.toNanos();
      boolean runEnded = false;
      while (System.nanoTime() < end && !delivered.containsAll(produced)) {
        int received = 0;
        for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofSeconds(1))) {
          received++;
          delivered.add(record.key());
        }
        // An ended run delivers nothing more: stop once the topic is drained.
        if (runEnded && received == 0) {
          break;
        }
        runEnded = run.isDone();
      }
    }
    return delivered;
  }

  private static String describe(CompletableFuture<Void> run) {
    try {
      run.getNow(null);
      return "";
    } catch (Exception e) {
      return e.getMessage();
    }
  }

  private static KafkaProducer<String, String> producer(KafkaContainer broker) {
    return new KafkaProducer<>(
        Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBootstrapServers()),
        new StringSerializer(),
        new StringSerializer());
  }

  private static void createTopic(KafkaContainer broker, String topic, int partitions)
      throws Exception {
    try (AdminClient admin =
        AdminClient.create(Map.of("bootstrap.servers", broker.getBootstrapServers()))) {
      admin
          .createTopics(List.of(new NewTopic(topic, partitions, (short) 1)))
          .all()
          .get(30, TimeUnit.SECONDS);
    }
  }

  private static int freePort() throws IOException {
    try (ServerSocketChannel channel = ServerSocketChannel.open()) {
      channel.bind(new InetSocketAddress(0));
      return ((InetSocketAddress) channel.getLocalAddress()).getPort();
    }
  }
}
