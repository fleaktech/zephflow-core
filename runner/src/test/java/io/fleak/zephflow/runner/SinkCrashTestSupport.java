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

import static io.fleak.zephflow.lib.utils.JsonUtils.fromJsonString;
import static io.fleak.zephflow.lib.utils.JsonUtils.toJsonString;
import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_NAME_INPUT_EVENT_COUNT;
import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_TAG_NODE_ID;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition.DagNode;
import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startable;
import org.testcontainers.lifecycle.Startables;

/**
 * Runs Kafka to a sink in a worker process of its own. The destination stops answering, the process
 * is killed with SIGKILL while its sink holds the records and the source tries to commit, the
 * destination answers again and another worker starts.
 */
abstract class SinkCrashTestSupport {

  static final int RECORDS = 200;
  static final String CREDENTIAL = "sink-credential";

  private static final String INPUT_TOPIC = "crash_input";
  private static final String GROUP = "crash_group";
  private static final String SINK = "sink";
  private static final long COMMIT_INTERVAL_MILLIS = 200;

  final KafkaContainer source = new KafkaContainer("apache/kafka-native:3.8.0");
  private final List<Process> workers = new ArrayList<>();

  @TempDir Path dir;

  /** The ids the destination holds, with an entry for each copy. */
  abstract Collection<String> delivered() throws Exception;

  /** Started together, because creating a container can take long on a busy machine. */
  List<Startable> containers() {
    return List.of(source);
  }

  @BeforeEach
  void startSource() throws Exception {
    Startables.deepStart(containers()).join();
    try (AdminClient admin = admin()) {
      admin
          .createTopics(List.of(new NewTopic(INPUT_TOPIC, 1, (short) 1)))
          .all()
          .get(30, TimeUnit.SECONDS);
    }
  }

  @AfterEach
  void stopWorkersAndSource() {
    workers.forEach(Process::destroyForcibly);
    source.stop();
  }

  /**
   * Kills the worker once its sink has taken every record and the source had time to commit. At
   * most {@code mayBeDelivered} records can have left it, and the source must not have committed
   * past the {@code confirmed} ones.
   */
  void crashWithRecordsHeld(
      Process worker, int confirmed, int mayBeDelivered, CheckedRunnable restoreDestination)
      throws Exception {
    await(worker, "the sink took every record", () -> Files.exists(ready(worker)));
    Thread.sleep(10 * COMMIT_INTERVAL_MILLIS);
    assertTrue(worker.isAlive(), () -> log(worker));

    worker.destroyForcibly();
    assertTrue(worker.waitFor(10, TimeUnit.SECONDS));
    restoreDestination.run();

    int delivered = delivered().size();
    assertTrue(delivered <= mayBeDelivered, delivered + " records were not held");
    assertEquals(confirmed, committed(), "source offset");
  }

  /**
   * The third retry shows that the sink does not give up: a bounded send stops at the third
   * attempt.
   */
  void awaitRetryPastTheLimit(Process worker) throws Exception {
    await(worker, "a third retry", () -> log(worker).contains("send failed (attempt 3), retrying"));
  }

  void awaitEveryRecordDelivered(Process worker) throws Exception {
    Set<String> expected = ids(0, RECORDS);
    await(worker, "every record delivered", () -> Set.copyOf(delivered()).equals(expected));
    await(worker, "every record committed", () -> committed() == RECORDS);
  }

  Process startWorker(
      String sinkCommand, Map<String, Object> sinkConfig, Map<String, String> credential)
      throws IOException {
    int index = workers.size();
    Path definition = dir.resolve("dag-" + index + ".json");
    Files.writeString(definition, toJsonString(definition(sinkCommand, sinkConfig, credential)));
    Process worker =
        new ProcessBuilder(
                ProcessHandle.current().info().command().orElse("java"),
                "-cp",
                System.getProperty("java.class.path"),
                Worker.class.getName(),
                definition.toString(),
                dir.resolve("ready-" + index).toString(),
                Integer.toString(RECORDS))
            .redirectErrorStream(true)
            .redirectOutput(dir.resolve("log-" + index).toFile())
            .start();
    workers.add(worker);
    return worker;
  }

  void produce(int from, int to) throws Exception {
    try (KafkaProducer<String, String> producer =
        new KafkaProducer<>(
            Map.of(
                "bootstrap.servers",
                source.getBootstrapServers(),
                // One batch, so the source reads the records together
                "linger.ms",
                "1000"),
            new StringSerializer(),
            new StringSerializer())) {
      ids(from, to)
          .forEach(
              id ->
                  producer.send(new ProducerRecord<>(INPUT_TOPIC, toJsonString(Map.of("id", id)))));
      producer.flush();
    }
  }

  static Set<String> ids(int from, int to) {
    return IntStream.range(from, to)
        .mapToObj("order-%03d"::formatted)
        .collect(Collectors.toCollection(TreeSet::new));
  }

  long committed() throws Exception {
    try (AdminClient admin = admin()) {
      return admin
          .listConsumerGroupOffsets(GROUP)
          .partitionsToOffsetAndMetadata()
          .get(15, TimeUnit.SECONDS)
          .values()
          .stream()
          .mapToLong(offset -> offset == null ? 0 : offset.offset())
          .sum();
    }
  }

  void await(Process worker, String what, Condition condition) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
    while (!condition.holds()) {
      if (!worker.isAlive() || System.nanoTime() > deadline) {
        throw new AssertionError("not reached: " + what + "\n" + log(worker));
      }
      Thread.sleep(100);
    }
  }

  Path ready(Process worker) {
    return dir.resolve("ready-" + workers.indexOf(worker));
  }

  private String log(Process worker) {
    try {
      return Files.readString(dir.resolve("log-" + workers.indexOf(worker)));
    } catch (IOException e) {
      return e.toString();
    }
  }

  private AdminClient admin() {
    return AdminClient.create(Map.of("bootstrap.servers", source.getBootstrapServers()));
  }

  private AdjacencyListDagDefinition definition(
      String sinkCommand, Map<String, Object> sinkConfig, Map<String, String> credential) {
    Map<String, Serializable> properties = new HashMap<>();
    properties.put(JobContext.FLAG_SKIP_RAW_DATA_SAMPLING, true);
    properties.put(CREDENTIAL, new HashMap<>(credential));
    Map<String, Object> sourceConfig =
        Map.of(
            "broker",
            source.getBootstrapServers(),
            "topic",
            INPUT_TOPIC,
            "groupId",
            GROUP,
            "commitBatchSize",
            RECORDS,
            "commitIntervalMs",
            COMMIT_INTERVAL_MILLIS,
            "decoding",
            Map.of("format", Map.of("type", "json", "mode", "object")),
            "properties",
            // The broker frees the killed worker's partition after this long
            Map.of("session.timeout.ms", "6000", "heartbeat.interval.ms", "1000"));
    return new AdjacencyListDagDefinition(
        JobContext.builder().otherProperties(properties).build(),
        List.of(
            new DagNode("source", "kafkasource", sourceConfig, List.of(SINK)),
            new DagNode(SINK, sinkCommand, sinkConfig, List.of())));
  }

  interface Condition {
    boolean holds() throws Exception;
  }

  interface CheckedRunnable {
    void run() throws Exception;
  }

  public static class Worker {
    public static void main(String[] args) throws Exception {
      JobConfig jobConfig =
          JobConfig.builder()
              .dagDefinition(
                  fromJsonString(
                      Files.readString(Path.of(args[0])), AdjacencyListDagDefinition.class))
              .jobId("crash_job")
              .environment("test_env")
              .service("test_service")
              .build();
      DagExecutor.createDagExecutor(
              jobConfig,
              DagExecutor.loadCommands(),
              new SinkInputSignal(Path.of(args[1]), Integer.parseInt(args[2])))
          .executeDag();
    }
  }

  private static final class SinkInputSignal extends MetricClientProvider.NoopMetricClientProvider {
    private final Path ready;
    private final int records;
    private final AtomicLong taken = new AtomicLong();

    SinkInputSignal(Path ready, int records) {
      this.ready = ready;
      this.records = records;
    }

    @Override
    public FleakCounter counter(String name, Map<String, String> tags) {
      if (!METRIC_NAME_INPUT_EVENT_COUNT.equals(name)
          || !SINK.equals(tags.get(METRIC_TAG_NODE_ID))) {
        return super.counter(name, tags);
      }
      return new NoopFleakCounter() {
        @Override
        public void increase(long n, Map<String, String> additionalTags) {
          if (taken.addAndGet(n) >= records) {
            try {
              Files.writeString(ready, "");
            } catch (IOException e) {
              throw new IllegalStateException(e);
            }
          }
        }
      };
    }
  }
}
