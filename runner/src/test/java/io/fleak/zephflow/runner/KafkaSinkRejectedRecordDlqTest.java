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

import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import io.fleak.zephflow.lib.deadletter.DeadLetter;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition.DagNode;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.SeekableByteArrayInput;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.MinIOContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Object;

/** A record the sink's broker rejects after the send returned reaches the DLQ before the commit. */
class KafkaSinkRejectedRecordDlqTest {

  private static final String INPUT_TOPIC = "rejected_input";
  private static final String OUTPUT_TOPIC = "rejected_output";
  private static final String GROUP = "rejected_group";
  private static final String BUCKET = "dead-letters";
  private static final String REGION = "us-east-1";
  private static final TopicPartition INPUT = new TopicPartition(INPUT_TOPIC, 0);
  private static final TopicPartition OUTPUT = new TopicPartition(OUTPUT_TOPIC, 0);

  private record StoredDeadLetter(String key, String nodeId, String errorMessage) {}

  private final ExecutorService pipeline = Executors.newSingleThreadExecutor();
  private final KafkaContainer broker = new KafkaContainer("apache/kafka-native:3.8.0");
  private final MinIOContainer store =
      new MinIOContainer(
              DockerImageName.parse("pgsty/minio:RELEASE.2026-08-04T00-00-00Z")
                  .asCompatibleSubstituteFor("minio/minio"))
          .withCommand("server /data");

  @TempDir Path dir;

  @BeforeEach
  void start() throws Exception {
    broker.start();
    store.start();
    try (AdminClient admin = admin()) {
      admin
          .createTopics(
              List.of(
                  new NewTopic(INPUT_TOPIC, 1, (short) 1),
                  new NewTopic(OUTPUT_TOPIC, 1, (short) 1)
                      .configs(Map.of("max.message.bytes", "1024"))))
          .all()
          .get(30, TimeUnit.SECONDS);
    }
    try (S3Client s3 = s3()) {
      s3.createBucket(b -> b.bucket(BUCKET));
    }
  }

  @AfterEach
  void stop() {
    pipeline.shutdownNow();
    store.stop();
    broker.stop();
  }

  @Test
  void theRecordTheBrokerRejectsForItsSizeIsDeadLetteredAndTheOthersAreDelivered()
      throws Exception {
    CompletableFuture<Boolean> run = CompletableFuture.supplyAsync(this::runPipeline, pipeline);
    try (KafkaProducer<String, String> producer =
        new KafkaProducer<>(
            Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBootstrapServers()),
            new StringSerializer(),
            new StringSerializer())) {
      producer.send(record("small-1", "x"));
      producer.send(record("too-large", incompressible(8192)));
      producer.send(record("small-2", "x")).get(30, TimeUnit.SECONDS);
    }

    try (AdminClient admin = admin()) {
      awaitCommittedThrough(admin, run, 3);
    }
    Files.writeString(controlFile(), "drain");
    run.get(60, TimeUnit.SECONDS);

    assertEquals(
        List.of(
            List.of("small-1", "small-2"),
            List.of(
                new StoredDeadLetter(
                    "too-large", "sink", "Kafka send failed (MESSAGE_TOO_LARGE)"))),
        List.of(deliveredKeys(), deadLetters()));
  }

  /** The sink's producer may compress, so a payload over the limit must stay over it. */
  private static String incompressible(int length) {
    return new Random(1)
        .ints(length, 'a', 'z' + 1)
        .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
        .toString();
  }

  private static ProducerRecord<String, String> record(String key, String payload) {
    return new ProducerRecord<>(
        INPUT_TOPIC, key, "{\"key\":\"" + key + "\",\"payload\":\"" + payload + "\"}");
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
              .listConsumerGroupOffsets(GROUP)
              .partitionsToOffsetAndMetadata()
              .get(15, TimeUnit.SECONDS)
              .get(INPUT);
      committed = position == null ? -1 : position.offset();
      if (committed >= offset) {
        return;
      }
      Thread.sleep(100);
    }
    throw new AssertionError("source committed only through " + committed);
  }

  private List<String> deliveredKeys() {
    List<String> keys = new ArrayList<>();
    try (KafkaConsumer<String, String> consumer =
        new KafkaConsumer<>(
            Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                broker.getBootstrapServers(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
                "false"),
            new StringDeserializer(),
            new StringDeserializer())) {
      consumer.assign(List.of(OUTPUT));
      consumer.seekToBeginning(List.of(OUTPUT));
      long end = consumer.endOffsets(List.of(OUTPUT), Duration.ofSeconds(30)).get(OUTPUT);
      while (consumer.position(OUTPUT, Duration.ofSeconds(10)) < end) {
        consumer.poll(Duration.ofMillis(200)).forEach(record -> keys.add(record.key()));
      }
    }
    return keys;
  }

  private List<StoredDeadLetter> deadLetters() throws Exception {
    List<StoredDeadLetter> deadLetters = new ArrayList<>();
    try (S3Client s3 = s3()) {
      for (S3Object object : s3.listObjectsV2(b -> b.bucket(BUCKET)).contents()) {
        if (!object.key().contains("/dead-letters/")) {
          continue;
        }
        byte[] content = s3.getObjectAsBytes(b -> b.bucket(BUCKET).key(object.key())).asByteArray();
        try (DataFileReader<DeadLetter> reader =
            new DataFileReader<>(
                new SeekableByteArrayInput(content), new SpecificDatumReader<>(DeadLetter.class))) {
          while (reader.hasNext()) {
            DeadLetter deadLetter = reader.next();
            deadLetters.add(
                new StoredDeadLetter(
                    StandardCharsets.UTF_8.decode(deadLetter.getKey()).toString(),
                    deadLetter.getNodeId().toString(),
                    deadLetter.getErrorMessage().toString()));
          }
        }
      }
    }
    return deadLetters;
  }

  private boolean runPipeline() {
    JobConfig jobConfig =
        JobConfig.builder()
            .dagDefinition(pipelineDefinition())
            .jobId("rejected_record_job")
            .environment("test_env")
            .service("test_service")
            .build();
    try {
      return DagExecutor.createDagExecutor(
              jobConfig,
              DagExecutor.loadCommands(),
              new MetricClientProvider.NoopMetricClientProvider())
          .executeDagWithRunFiles(null, controlFile());
    } catch (Exception e) {
      throw new CompletionException(e);
    }
  }

  private AdjacencyListDagDefinition pipelineDefinition() {
    Map<String, Serializable> otherProperties = new HashMap<>();
    otherProperties.put(JobContext.DATA_KEY_PREFIX, "pipeline");
    otherProperties.put(JobContext.FLAG_SKIP_RAW_DATA_SAMPLING, true);
    return AdjacencyListDagDefinition.builder()
        .jobContext(
            JobContext.builder()
                .otherProperties(otherProperties)
                .dlqConfig(
                    JobContext.S3DlqConfig.builder()
                        .region(REGION)
                        .bucket(BUCKET)
                        .batchSize(100)
                        .flushIntervalMillis(60_000)
                        .accessKeyId(store.getUserName())
                        .secretAccessKey(store.getPassword())
                        .s3EndpointOverride(store.getS3URL())
                        .build())
                .build())
        .dag(
            List.of(
                DagNode.builder()
                    .id("source")
                    .commandName("kafkasource")
                    .config(
                        Map.of(
                            "broker",
                            broker.getBootstrapServers(),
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
                            broker.getBootstrapServers(),
                            "topic",
                            OUTPUT_TOPIC,
                            "partitionKeyFieldExpressionStr",
                            "$.key",
                            "encoding",
                            Map.of("format", Map.of("type", "json", "mode", "object")),
                            // A batch of its own, so the broker rejects only this record
                            "properties",
                            Map.of("batch.size", "0")))
                    .outputs(List.of())
                    .build()))
        .build();
  }

  private AdminClient admin() {
    return AdminClient.create(Map.of("bootstrap.servers", broker.getBootstrapServers()));
  }

  private S3Client s3() {
    return new AwsClientFactory()
        .createS3Client(
            REGION,
            new UsernamePasswordCredential(store.getUserName(), store.getPassword()),
            store.getS3URL());
  }

  private Path controlFile() {
    return dir.resolve("control");
  }
}
