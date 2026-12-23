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
import static org.junit.jupiter.api.Assertions.assertNull;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.kafka.KafkaContainer;

/** Explicit regression for committing source offsets past missing Kafka deliveries. */
public class KafkaSinkBrokerRestartTest {

  private static final String KAFKA_IMAGE = "apache/kafka-native:3.8.0";
  private static final String INPUT_TOPIC = "restart_input";
  private static final String OUTPUT_TOPIC = "restart_output";
  private static final String GROUP = "restart_group";
  private static final String MARKER = "k0";
  private static final int BURST_SIZE = 50;
  private static final List<TopicPartition> OUTPUT =
      List.of(
          new TopicPartition(OUTPUT_TOPIC, 0),
          new TopicPartition(OUTPUT_TOPIC, 1),
          new TopicPartition(OUTPUT_TOPIC, 2));

  // Kafka instantiates the interceptor by name. This task runs a single test and a single
  // instrumented producer. The retry has no interceptor.
  private static volatile Interruption interruption;
  private final ExecutorService pipeline = Executors.newSingleThreadExecutor();
  private CompletableFuture<Boolean> run;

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
    createTopic(sinkBroker, OUTPUT_TOPIC, OUTPUT.size());
  }

  @AfterEach
  void tearDown() throws Exception {
    try {
      if (interruption != null) interruption.release();
      if (run != null && !run.isDone()) {
        Files.writeString(controlFile(), "drain");
        run.handle((ok, failure) -> failure).get(30, TimeUnit.SECONDS);
      }
    } finally {
      pipeline.shutdownNow();
      interruption = null;
      try {
        if (sinkBroker != null) sinkBroker.stop();
      } finally {
        if (sourceBroker != null) sourceBroker.stop();
      }
      assertTrue(pipeline.awaitTermination(30, TimeUnit.SECONDS), "pipeline still running");
    }
  }

  @Test
  void retryDeliversEveryKeyAfterInterruptedBurst() throws Exception {
    var probe = new Interruption();
    interruption = probe;
    startPipeline(
        Map.of(
            "delivery.timeout.ms",
            "3000",
            "request.timeout.ms",
            "1000",
            "linger.ms",
            "10",
            ProducerConfig.INTERCEPTOR_CLASSES_CONFIG,
            BurstObserver.class.getName()));

    try (var admin =
            AdminClient.create(Map.of("bootstrap.servers", sourceBroker.getBootstrapServers()));
        var producer = producer(sourceBroker)) {
      long marker = send(producer, MARKER).get(30, TimeUnit.SECONDS).offset();
      readOutput(true);
      awaitCommit(admin, marker + 1);

      probe.armed = true;
      Map<String, Future<RecordMetadata>> sends = new LinkedHashMap<>();
      for (int i = 1; i <= BURST_SIZE; i++) {
        String key = "k" + i;
        sends.put(key, send(producer, key));
      }
      var docker = sinkBroker.getDockerClient();
      String id = sinkBroker.getContainerId();
      try {
        CompletableFuture.anyOf(probe.burstStarted, run).get(60, TimeUnit.SECONDS);
        requireRunning();
        // Keep the marker's connection open but prevent the broker from acknowledging
        // the first burst record before Docker can interrupt the outstanding send.
        docker.pauseContainerCmd(id).exec();
        try {
          probe.brokerPaused.complete(null);
          CompletableFuture.anyOf(probe.outstanding, run).get(60, TimeUnit.SECONDS);
          requireRunning();
        } finally {
          docker.killContainerCmd(id).exec();
        }
        assertEquals(Boolean.FALSE, docker.inspectContainerCmd(id).exec().getState().getRunning());
      } finally {
        probe.release();
      }

      Map<String, Long> offsets = new LinkedHashMap<>();
      for (var sent : sends.entrySet()) {
        offsets.put(sent.getKey(), sent.getValue().get(30, TimeUnit.SECONDS).offset());
      }
      var outcome = run.handle((ok, error) -> error);
      CompletableFuture.anyOf(probe.failedSend, outcome).get(60, TimeUnit.SECONDS);
      Throwable failure;
      try {
        failure = outcome.get(15, TimeUnit.SECONDS);
      } catch (TimeoutException stillRunning) {
        // The pre-fix runner can stay alive after a rejected send. Stop it before replay.
        System.out.println("Committed while still running " + committed(admin));
        Files.writeString(controlFile(), "drain");
        failure = outcome.get(60, TimeUnit.SECONDS);
        Files.deleteIfExists(controlFile());
      }
      long next = committed(admin);

      // Restart the same container. Snapshot through every end offset before starting replay.
      sinkBroker.getDockerClient().startContainerCmd(sinkBroker.getContainerId()).exec();
      Set<String> retained = readOutput(false);
      Set<String> missing = new HashSet<>(offsets.keySet());
      missing.removeAll(retained);
      startPipeline(Map.of());
      awaitCommit(admin, offsets.get("k" + BURST_SIZE) + 1);
      Files.writeString(controlFile(), "drain");
      assertTrue(run.get(60, TimeUnit.SECONDS), "retry did not drain");
      Set<String> delivered = readOutput(false);
      var skipped =
          missing.stream().filter(k -> offsets.get(k) < next && !delivered.contains(k)).toList();
      System.out.printf(
          "outstanding=%d async=%s rejected=%s run=%s marker=%d next=%d offsets=%s missing=%s"
              + " afterRetry=%s%n",
          probe.outstanding.join(),
          probe.asyncFailure,
          probe.rejected,
          failure,
          marker,
          next,
          offsets,
          missing,
          delivered);

      assertNull(probe.coordinationFailure, "interceptor could not wait for the broker stop");
      assertTrue(probe.failedSend.isDone(), "no failed send");
      assertTrue(retained.contains(MARKER), "restart lost the marker");
      assertFalse(missing.isEmpty(), "no missing delivery before replay");
      assertTrue(next >= marker + 1, "marker commit disappeared");
      // The historical control must fail specifically here, after the same group caught up.
      assertTrue(skipped.isEmpty(), "Kafka replay skipped committed keys " + skipped);
      assertTrue(
          next <= missing.stream().mapToLong(offsets::get).min().orElseThrow(),
          "committed past missing delivery");
      assertTrue(probe.asyncFailure != null, "no failed asynchronous acknowledgement");
      assertTrue(
          causedBy(failure, DeliveryNotConfirmedException.class),
          "unexpected run outcome " + failure);
      assertTrue(delivered.contains(MARKER));
      assertTrue(delivered.containsAll(offsets.keySet()), "retry lost keys");
    }
  }

  private static Future<RecordMetadata> send(KafkaProducer<String, String> producer, String key) {
    return producer.send(new ProducerRecord<>(INPUT_TOPIC, key, "{\"key\":\"" + key + "\"}"));
  }

  private static long committed(AdminClient admin) throws Exception {
    var offset =
        admin
            .listConsumerGroupOffsets(GROUP)
            .partitionsToOffsetAndMetadata()
            .get(15, TimeUnit.SECONDS)
            .get(new TopicPartition(INPUT_TOPIC, 0));
    return offset == null ? -1 : offset.offset();
  }

  private void awaitCommit(AdminClient admin, long expected) throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
    long next;
    do {
      requireRunning();
      next = committed(admin);
      // On the historical implementation the group may already have committed the whole
      // burst. Require the retry to have joined and been assigned the input before draining.
      if (next >= expected && hasInputAssignment(admin)) {
        assertEquals(expected, next, "committed next offset");
        requireRunning();
        return;
      }
      Thread.sleep(100);
    } while (System.nanoTime() < deadline);
    throw new AssertionError(
        "Group did not reach " + expected + " with an assigned input, last offset " + next);
  }

  private static boolean hasInputAssignment(AdminClient admin) throws Exception {
    var group =
        admin.describeConsumerGroups(List.of(GROUP)).all().get(15, TimeUnit.SECONDS).get(GROUP);
    return group.members().stream()
        .anyMatch(
            member ->
                member.assignment().topicPartitions().contains(new TopicPartition(INPUT_TOPIC, 0)));
  }

  private void requireRunning() throws Exception {
    if (run.isDone()) {
      run.get();
      throw new AssertionError("pipeline stopped prematurely");
    }
  }

  private Set<String> readOutput(boolean awaitMarker) throws Exception {
    Set<String> keys = new HashSet<>();
    try (KafkaConsumer<String, String> consumer =
        new KafkaConsumer<>(
            Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, sinkBroker.getBootstrapServers(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"),
            new StringDeserializer(),
            new StringDeserializer())) {
      consumer.assign(OUTPUT);
      consumer.seekToBeginning(OUTPUT);
      // endOffsets waits for metadata and leaders on every partition, including after restart.
      var ends = consumer.endOffsets(OUTPUT, Duration.ofSeconds(60));
      long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
      do {
        if (awaitMarker) requireRunning();
        for (var record : consumer.poll(Duration.ofMillis(200))) keys.add(record.key());
        if (awaitMarker
            ? keys.contains(MARKER)
            : OUTPUT.stream()
                .allMatch(p -> consumer.position(p, Duration.ofSeconds(10)) >= ends.get(p)))
          return keys;
      } while (System.nanoTime() < deadline);
      throw new AssertionError("incomplete destination read " + keys);
    }
  }

  private static final class Interruption {
    volatile boolean armed;
    final CompletableFuture<Void> burstStarted = new CompletableFuture<>();
    final CompletableFuture<Void> brokerPaused = new CompletableFuture<>();
    final CompletableFuture<Integer> outstanding = new CompletableFuture<>();
    final CompletableFuture<Void> brokerStopped = new CompletableFuture<>();
    final CompletableFuture<Void> failedSend = new CompletableFuture<>();
    volatile Exception coordinationFailure;
    volatile Exception asyncFailure;
    volatile Exception rejected;

    void release() {
      brokerPaused.complete(null);
      brokerStopped.complete(null);
    }
  }

  public static final class BurstObserver implements ProducerInterceptor<byte[], byte[]> {
    private final Interruption probe = interruption;
    private final AtomicInteger pending = new AtomicInteger();
    private volatile Thread sender;

    @Override
    public ProducerRecord<byte[], byte[]> onSend(ProducerRecord<byte[], byte[]> record) {
      sender = Thread.currentThread();
      if (probe.armed && probe.burstStarted.complete(null)) await(probe.brokerPaused);
      int prior = pending.getAndIncrement();
      if (prior > 0 && probe.outstanding.complete(prior)) await(probe.brokerStopped);
      return record;
    }

    private void await(CompletableFuture<Void> signal) {
      try {
        signal.get(30, TimeUnit.SECONDS);
      } catch (Exception e) {
        // Kafka catches interceptor exceptions. Propagate a failed handshake to the test.
        probe.coordinationFailure = e;
      }
    }

    @Override
    public void onAcknowledgement(RecordMetadata metadata, Exception error) {
      pending.decrementAndGet();
      if (error == null) return;
      if (Thread.currentThread() == sender) probe.rejected = error;
      else probe.asyncFailure = error;
      probe.failedSend.complete(null);
    }

    @Override
    public void configure(Map<String, ?> config) {}

    @Override
    public void close() {}
  }

  private static boolean causedBy(Throwable failure, Class<? extends Throwable> type) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (type.isInstance(cause)) {
        return true;
      }
    }
    return false;
  }

  private void startPipeline(Map<String, String> sinkProperties) {
    run = CompletableFuture.supplyAsync(() -> runPipeline(sinkProperties), pipeline);
  }

  private boolean runPipeline(Map<String, String> sinkProperties) {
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
      return executor.executeDagWithRunFiles(null, controlFile());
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
                            GROUP,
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
