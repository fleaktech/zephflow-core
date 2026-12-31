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

import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_NAME_SINK_ERROR_COUNT;

import com.sun.net.httpserver.HttpServer;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import io.fleak.zephflow.lib.deadletter.DeadLetter;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition.DagNode;
import java.io.Serializable;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.SeekableByteArrayInput;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.MinIOContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Object;

/** Runs a source to a sink that rejects a record, with an S3 dead-letter queue. */
abstract class RejectedRecordDlqTestSupport {

  static final String REGION = "us-east-1";
  static final String CREDENTIAL = "sink-credential";

  record StoredDeadLetter(String key, String value, String nodeId, String errorMessage) {}

  private final ExecutorService pipeline = Executors.newSingleThreadExecutor();
  final AtomicLong sinkErrors = new AtomicLong();
  static final KafkaContainer broker = new KafkaContainer("apache/kafka-native:3.8.0");
  static final MinIOContainer store =
      new MinIOContainer(
              DockerImageName.parse("pgsty/minio:RELEASE.2026-08-04T00-00-00Z")
                  .asCompatibleSubstituteFor("minio/minio"))
          .withCommand("server /data");

  /** The containers serve every test of a class, so each test has its own topics and buckets. */
  final String testId = UUID.randomUUID().toString();

  private final String inputTopic = "input-" + testId;
  private final String group = "group-" + testId;
  private final String deadLetterBucket = "dead-letters-" + testId;

  @TempDir Path dir;

  @BeforeAll
  static void startContainers() {
    Startables.deepStart(broker, store).join();
  }

  @AfterAll
  static void stopContainers() {
    store.stop();
    broker.stop();
  }

  @BeforeEach
  void start() throws Exception {
    createTopic(new NewTopic(inputTopic, 1, (short) 1));
    try (S3Client s3 = s3()) {
      s3.createBucket(b -> b.bucket(deadLetterBucket));
    }
  }

  void createTopic(NewTopic topic) throws Exception {
    try (AdminClient admin = admin()) {
      admin.createTopics(List.of(topic)).all().get(30, TimeUnit.SECONDS);
    }
  }

  @AfterEach
  void stop() {
    pipeline.shutdownNow();
  }

  /** Runs the pipeline until the source has committed every message, then drains it. */
  void runUntilCommitted(
      DagNode sink, Map<String, String> sinkCredential, Map<String, String> valueByKey)
      throws Exception {
    runUntilCommitted(List.of(sink), sinkCredential, valueByKey);
  }

  /** The nodes after the source, the one it feeds first. */
  void runUntilCommitted(
      List<DagNode> downstream, Map<String, String> sinkCredential, Map<String, String> valueByKey)
      throws Exception {
    List<DagNode> nodes = new ArrayList<>(downstream);
    nodes.addFirst(kafkaSource(downstream.getFirst().getId()));
    CompletableFuture<Boolean> run =
        CompletableFuture.supplyAsync(() -> runPipeline(nodes, sinkCredential), pipeline);
    try (KafkaProducer<String, String> producer =
        new KafkaProducer<>(
            Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBootstrapServers()),
            new StringSerializer(),
            new StringSerializer())) {
      valueByKey.forEach(
          (key, value) -> producer.send(new ProducerRecord<>(inputTopic, key, value)));
      producer.flush();
    }
    try (AdminClient admin = admin()) {
      awaitCommittedThrough(admin, run, valueByKey.size());
    }
    Files.writeString(controlFile(), "drain");
    run.get(60, TimeUnit.SECONDS);
  }

  /** Runs an Elasticsearch source, which never commits, over one page of documents to its end. */
  void runSearchToEnd(
      List<String> documents, Map<String, String> sinkCredential, DagNode... downstream)
      throws Exception {
    String page =
        "{\"_scroll_id\":\"s\",\"hits\":{\"hits\":["
            + documents.stream()
                .map(source -> "{\"_id\":\"1\",\"_index\":\"events\",\"_source\":" + source + "}")
                .collect(Collectors.joining(","))
            + "]}}";
    String lastPage = "{\"_scroll_id\":\"s\",\"hits\":{\"hits\":[]}}";
    HttpServer elasticsearch = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    elasticsearch.createContext(
        "/",
        exchange -> {
          exchange.getRequestBody().readAllBytes();
          boolean first = exchange.getRequestURI().getPath().startsWith("/events/");
          byte[] body = (first ? page : lastPage).getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(200, body.length);
          exchange.getResponseBody().write(body);
          exchange.close();
        });
    elasticsearch.start();
    try {
      DagNode source =
          DagNode.builder()
              .id("source")
              .commandName("elasticsearchsource")
              .config(
                  Map.of(
                      "host",
                      "http://127.0.0.1:" + elasticsearch.getAddress().getPort(),
                      "index",
                      "events"))
              .outputs(List.of(downstream[0].getId()))
              .build();
      List<DagNode> nodes = new ArrayList<>(List.of(downstream));
      nodes.addFirst(source);
      CompletableFuture.supplyAsync(() -> runPipeline(nodes, sinkCredential), pipeline)
          .get(120, TimeUnit.SECONDS);
    } finally {
      elasticsearch.stop(0);
    }
  }

  private void awaitCommittedThrough(AdminClient admin, CompletableFuture<Boolean> run, long offset)
      throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
    long committed = -1;
    while (System.nanoTime() < deadline) {
      if (run.isDone()) {
        run.get();
        throw new AssertionError("pipeline stopped before it committed");
      }
      var position =
          admin
              .listConsumerGroupOffsets(group)
              .partitionsToOffsetAndMetadata()
              .get(15, TimeUnit.SECONDS)
              .get(new TopicPartition(inputTopic, 0));
      committed = position == null ? -1 : position.offset();
      if (committed >= offset) {
        return;
      }
      Thread.sleep(100);
    }
    throw new AssertionError("source committed only through " + committed);
  }

  List<StoredDeadLetter> deadLetters() throws Exception {
    List<StoredDeadLetter> deadLetters = new ArrayList<>();
    try (S3Client s3 = s3()) {
      for (S3Object object : s3.listObjectsV2(b -> b.bucket(deadLetterBucket)).contents()) {
        if (!object.key().contains("/dead-letters/")) {
          continue;
        }
        byte[] content =
            s3.getObjectAsBytes(b -> b.bucket(deadLetterBucket).key(object.key())).asByteArray();
        try (DataFileReader<DeadLetter> reader =
            new DataFileReader<>(
                new SeekableByteArrayInput(content), new SpecificDatumReader<>(DeadLetter.class))) {
          while (reader.hasNext()) {
            DeadLetter deadLetter = reader.next();
            deadLetters.add(
                new StoredDeadLetter(
                    text(deadLetter.getKey()),
                    text(deadLetter.getValue()),
                    deadLetter.getNodeId().toString(),
                    deadLetter.getErrorMessage().toString()));
          }
        }
      }
    }
    return deadLetters;
  }

  private static String text(ByteBuffer bytes) {
    return bytes == null ? null : StandardCharsets.UTF_8.decode(bytes).toString();
  }

  private boolean runPipeline(List<DagNode> nodes, Map<String, String> sinkCredential) {
    JobConfig jobConfig =
        JobConfig.builder()
            .dagDefinition(pipelineDefinition(nodes, sinkCredential))
            .jobId("rejected_record_job")
            .environment("test_env")
            .service("test_service")
            .build();
    try {
      return DagExecutor.createDagExecutor(
              jobConfig, DagExecutor.loadCommands(), new SinkErrorCounts())
          .executeDagWithRunFiles(null, controlFile());
    } catch (Exception e) {
      throw new CompletionException(e);
    }
  }

  private AdjacencyListDagDefinition pipelineDefinition(
      List<DagNode> nodes, Map<String, String> sinkCredential) {
    Map<String, Serializable> otherProperties = new HashMap<>();
    otherProperties.put(JobContext.DATA_KEY_PREFIX, "pipeline");
    otherProperties.put(JobContext.FLAG_SKIP_RAW_DATA_SAMPLING, true);
    otherProperties.put(CREDENTIAL, new HashMap<>(sinkCredential));
    return AdjacencyListDagDefinition.builder()
        .jobContext(
            JobContext.builder()
                .otherProperties(otherProperties)
                .dlqConfig(
                    JobContext.S3DlqConfig.builder()
                        .region(REGION)
                        .bucket(deadLetterBucket)
                        .batchSize(100)
                        .flushIntervalMillis(60_000)
                        .accessKeyId(store.getUserName())
                        .secretAccessKey(store.getPassword())
                        .s3EndpointOverride(store.getS3URL())
                        .build())
                .build())
        .dag(nodes)
        .build();
  }

  private DagNode kafkaSource(String output) {
    return DagNode.builder()
        .id("source")
        .commandName("kafkasource")
        .config(
            Map.of(
                "broker",
                broker.getBootstrapServers(),
                "topic",
                inputTopic,
                "groupId",
                group,
                "decoding",
                Map.of("format", Map.of("type", "json", "mode", "object"))))
        .outputs(List.of(output))
        .build();
  }

  private AdminClient admin() {
    return AdminClient.create(Map.of("bootstrap.servers", broker.getBootstrapServers()));
  }

  S3Client s3() {
    return new AwsClientFactory()
        .createS3Client(
            REGION,
            new UsernamePasswordCredential(store.getUserName(), store.getPassword()),
            store.getS3URL());
  }

  private Path controlFile() {
    return dir.resolve("control");
  }

  private final class SinkErrorCounts extends MetricClientProvider.NoopMetricClientProvider {
    @Override
    public FleakCounter counter(String name, Map<String, String> tags) {
      if (!METRIC_NAME_SINK_ERROR_COUNT.equals(name)) {
        return super.counter(name, tags);
      }
      return new NoopFleakCounter() {
        @Override
        public void increase(long n, Map<String, String> additionalTags) {
          sinkErrors.addAndGet(n);
        }
      };
    }
  }
}
