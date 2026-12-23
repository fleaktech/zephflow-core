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
package io.fleak.zephflow.lib.commands.kafkasource;

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static io.fleak.zephflow.lib.utils.JsonUtils.fromJsonString;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;

import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.commands.JsonConfigParser;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.commands.kafkasink.KafkaSinkCommand;
import io.fleak.zephflow.lib.commands.kafkasink.KafkaSinkCommandFactory;
import io.fleak.zephflow.lib.commands.kafkasink.KafkaSinkDto;
import io.fleak.zephflow.lib.commands.source.SourceTestWorker;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.dlq.DlqWriterFactory;
import io.fleak.zephflow.lib.kafka.KafkaHealthMonitor;
import io.fleak.zephflow.lib.kafka.ScheduledKafkaHealthMonitor;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import io.fleak.zephflow.lib.serdes.decode.config.DecodingConfig;
import io.fleak.zephflow.lib.serdes.decode.config.JsonFormatConfig;
import io.fleak.zephflow.lib.serdes.encode.EncodeTestSupport;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import lombok.Getter;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

@Testcontainers
public class KafkaSourceCommandTest {

  private static final String TOPIC_NAME = "test_topic";

  @Container
  private static final KafkaContainer KAFKA_CONTAINER =
      new KafkaContainer("apache/kafka-native:3.8.0");

  private static AdminClient adminClient;
  private static KafkaProducer<byte[], byte[]> producer;

  @BeforeAll
  static void setupKafka() throws Exception {
    // Create AdminClient to manage topics
    Properties adminProps = new Properties();
    adminProps.put(
        AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_CONTAINER.getBootstrapServers());
    adminClient = AdminClient.create(adminProps);

    // Create topic
    NewTopic newTopic = new NewTopic(TOPIC_NAME, 1, (short) 1);
    adminClient.createTopics(Collections.singleton(newTopic)).all().get(30, TimeUnit.SECONDS);

    // Setup producer to send test messages
    Properties producerProps = new Properties();
    producerProps.put(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_CONTAINER.getBootstrapServers());
    producerProps.put(
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    producerProps.put(
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    producer = new KafkaProducer<>(producerProps);
  }

  @AfterAll
  static void tearDown() {
    if (producer != null) {
      producer.close();
    }
    if (adminClient != null) {
      adminClient.close();
    }
    if (KAFKA_CONTAINER.isRunning()) {
      KAFKA_CONTAINER.stop();
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
  void sourceCommandPreservesKafkaHeadersAndKeys(boolean automatic) throws Exception {
    String topic = "metadata-" + UUID.randomUUID();
    adminClient
        .createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
        .all()
        .get(30, TimeUnit.SECONDS);
    byte[] key = "source-key".getBytes(StandardCharsets.UTF_8);
    for (int index = 0; index < 3; index++) {
      var message =
          new ProducerRecord<byte[], byte[]>(
              topic,
              index < 2 ? key : null,
              ("{\"id\":" + index + "}").getBytes(StandardCharsets.UTF_8));
      if (index == 0) message.headers().add("source", "zażółć".getBytes(StandardCharsets.UTF_8));
      producer.send(message).get(30, TimeUnit.SECONDS);
    }
    KafkaSourceCommand command =
        new KafkaSourceCommandFactory().createCommand("metadata", TestUtils.JOB_CONTEXT);
    var config =
        KafkaSourceDto.Config.builder()
            .broker(KAFKA_CONTAINER.getBootstrapServers())
            .topic(topic)
            .groupId("metadata-" + UUID.randomUUID())
            .properties(Map.of("auto.offset.reset", "earliest"))
            .decoding(
                new DecodingConfig(
                    null,
                    automatic
                        ? new io.fleak.zephflow.lib.serdes.decode.config.AutoFormatConfig()
                        : new JsonFormatConfig(JsonFormatConfig.Mode.OBJECT)))
            .build();
    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));
    var received = Collections.synchronizedList(new ArrayList<RecordFleakData>());
    var completed = new java.util.concurrent.CountDownLatch(3);
    SourceEventAcceptor acceptor =
        new SourceEventAcceptor() {
          @Override
          public void terminate() {}

          @Override
          public void accept(List<RecordFleakData> records) {
            received.addAll(records);
            records.forEach(ignored -> completed.countDown());
          }
        };
    var executor = Executors.newSingleThreadExecutor();
    Future<?> execution = null;
    try {
      command.initialize(new MetricClientProvider.NoopMetricClientProvider());
      execution = executor.submit(() -> command.execute("test-user", acceptor));
      assertTrue(completed.await(30, TimeUnit.SECONDS), "three Kafka messages were not delivered");
    } finally {
      if (execution != null) execution.cancel(true);
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
      command.terminate();
    }
    assertEquals(3, received.size());
    for (int index = 0; index < received.size(); index++) {
      RecordFleakData record = received.get(index);
      if (automatic) {
        assertEquals(
            "{\"id\":" + index + "}",
            io.fleak.zephflow.lib.serdes.decode.auto.FormatRecord.text(record));
        record = io.fleak.zephflow.lib.serdes.decode.auto.FormatRecord.project(record);
      }
      Map<String, Object> expected = new LinkedHashMap<>(Map.of("id", (long) index));
      if (index < 2) expected.put("__md_key", Base64.getEncoder().encodeToString(key));
      if (index == 0) expected.put("__md_kafka_header_source", "zażółć");
      assertEquals(expected, record.unwrap());
    }
  }

  @Test
  public void testReadFromRealKafka() throws Exception {
    TestSourceEventAcceptor eventConsumer = new TestSourceEventAcceptor();
    sendTestMessages(1);
    TopicPartition partition = new TopicPartition(TOPIC_NAME, 0);
    long end =
        adminClient
            .listOffsets(Map.of(partition, OffsetSpec.latest()))
            .all()
            .get(10, TimeUnit.SECONDS)
            .get(partition)
            .offset();
    assertEquals(3L, end);
    var clients = new LatestOffsetClients(partition, end);
    var kafkaSourceCommand =
        new KafkaSourceCommand(
            "my_node",
            TestUtils.JOB_CONTEXT,
            new JsonConfigParser<>(KafkaSourceDto.Config.class),
            new KafkaSourceConfigValidator(),
            clients);

    KafkaSourceDto.Config config =
        KafkaSourceDto.Config.builder()
            .broker(KAFKA_CONTAINER.getBootstrapServers())
            .topic(TOPIC_NAME)
            .decoding(Decodings.autoCompression(Decodings.JSON_OBJECT))
            .groupId("test-group-" + System.currentTimeMillis())
            .properties(Map.of("auto.offset.reset", "latest"))
            .build();

    kafkaSourceCommand.parseAndValidateArg(
        OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));

    try (var worker = new SourceTestWorker(kafkaSourceCommand, eventConsumer, clients)) {
      worker.await(ignored -> clients.ready, Duration.ofSeconds(30), "latest offset after batch 1");
      sendTestMessages(2);
      worker.await(
          ignored -> eventConsumer.getReceivedEvents().size() >= 3,
          Duration.ofSeconds(30),
          "batch 2");
    }
    var received = eventConsumer.getReceivedEvents();
    assertEquals(3, received.size());
    assertEquals(
        List.of(2L, 2L, 2L), received.stream().map(event -> event.unwrap().get("batch")).toList());
    assertEquals(
        List.of(1L, 2L, 3L), received.stream().map(event -> event.unwrap().get("id")).toList());
  }

  private static final class LatestOffsetClients extends KafkaConsumerClientFactory
      implements AutoCloseable {
    private final TopicPartition partition;
    private final long end;
    private volatile boolean ready;
    private KafkaConsumer<byte[], byte[]> consumer;
    private AdminClient monitorAdmin;
    private ScheduledKafkaHealthMonitor monitor;

    LatestOffsetClients(TopicPartition partition, long end) {
      this.partition = partition;
      this.end = end;
    }

    @Override
    public KafkaConsumer<byte[], byte[]> createKafkaConsumer(Properties props) {
      consumer =
          new KafkaConsumer<byte[], byte[]>(props) {
            @Override
            public ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
              var records = super.poll(timeout);
              if (!ready) {
                assertTrue(
                    records.isEmpty(), "received batch 1 before resolving the latest offset");
                if (assignment().equals(Set.of(partition))) {
                  try {
                    assertEquals(
                        end, position(partition, Duration.ofSeconds(1)), "wrong starting offset");
                    ready = true;
                  } catch (org.apache.kafka.common.errors.TimeoutException pending) {
                    // A partition assignment can precede offset resolution. Retry on the next poll.
                  }
                }
              }
              return records;
            }

            @Override
            public void close() {
              super.close();
              LatestOffsetClients.this.consumer = null;
            }
          };
      return consumer;
    }

    @Override
    public KafkaHealthMonitor createAndStartHealthMonitor(
        Properties props, long interval, ScheduledKafkaHealthMonitor.HealthListener listener) {
      monitorAdmin = AdminClient.create(props);
      monitor = new ScheduledKafkaHealthMonitor(monitorAdmin, interval, listener);
      monitor.start();
      return monitor;
    }

    @Override
    public void close() {
      try {
        // If initialization failed before publishing a context, the command cannot close it.
        if (consumer != null) consumer.close(Duration.ofSeconds(5));
      } finally {
        if (monitor != null) monitor.stop();
        // Stopping between checks skips the monitor's run() finally block.
        if (monitorAdmin != null) monitorAdmin.close(Duration.ofSeconds(5));
      }
    }
  }

  // A mistyped topic must not be created on the broker as a side effect of subscribing, and the
  // command must fail at initialization instead of polling an empty assignment forever.
  @Test
  public void testMissingTopicFailsFastWithoutCreatingIt() throws Exception {
    String missingTopic = "missing_topic_" + System.currentTimeMillis();
    KafkaSourceCommand kafkaSourceCommand = createCommand(missingTopic, Map.of());

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                kafkaSourceCommand.initialize(new MetricClientProvider.NoopMetricClientProvider()));

    assertTrue(e.getMessage().contains(missingTopic), e.getMessage());
    assertFalse(adminClient.listTopics().names().get(30, TimeUnit.SECONDS).contains(missingTopic));
  }

  // Explicit opt-in keeps the old behaviour: no existence check, and the broker creates the topic
  // when the consumer subscribes (the test broker runs with auto.create.topics.enable=true).
  @Test
  public void testMissingTopicIsCreatedWhenAutoCreateExplicitlyAllowed() throws Exception {
    String topic = "opt_in_topic_" + System.currentTimeMillis();
    KafkaSourceCommand kafkaSourceCommand =
        createCommand(topic, Map.of("allow.auto.create.topics", "true"));

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> future =
          executor.submit(
              () -> {
                kafkaSourceCommand.initialize(new MetricClientProvider.NoopMetricClientProvider());
                kafkaSourceCommand.execute("test_user", new TestSourceEventAcceptor());
                return null;
              });
      try {
        long deadline = System.currentTimeMillis() + 30_000;
        boolean created = false;
        while (!created && System.currentTimeMillis() < deadline) {
          Thread.sleep(500);
          created = adminClient.listTopics().names().get(10, TimeUnit.SECONDS).contains(topic);
        }
        assertTrue(created, "expected the broker to auto-create " + topic);
      } finally {
        future.cancel(true);
      }
    } finally {
      executor.shutdownNow();
      //noinspection ResultOfMethodCallIgnored
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  // Source with default consumer properties (earliest offset reset) piped into the Kafka sink:
  // messages produced both before and after the source starts must all reach the output topic.
  @Test
  public void testSourceWithDefaultPropertiesPipedIntoSink() throws Exception {
    String inputTopic = "source_to_sink_in";
    String outputTopic = "source_to_sink_out";
    adminClient
        .createTopics(
            List.of(
                new NewTopic(inputTopic, 1, (short) 1), new NewTopic(outputTopic, 1, (short) 1)))
        .all()
        .get(30, TimeUnit.SECONDS);

    KafkaSinkCommand kafkaSinkCommand =
        (KafkaSinkCommand)
            new KafkaSinkCommandFactory().createCommand("sink_node", TestUtils.JOB_CONTEXT);
    KafkaSinkDto.Config sinkConfig =
        KafkaSinkDto.Config.builder()
            .broker(KAFKA_CONTAINER.getBootstrapServers())
            .topic(outputTopic)
            .encoding(EncodeTestSupport.format("{\"type\":\"json\",\"mode\":\"object\"}"))
            .build();
    kafkaSinkCommand.parseAndValidateArg(
        OBJECT_MAPPER.convertValue(sinkConfig, new TypeReference<>() {}));
    kafkaSinkCommand.initialize(new MetricClientProvider.NoopMetricClientProvider());
    SourceEventAcceptor sinkAcceptor =
        new SourceEventAcceptor() {
          @Override
          public void terminate() {}

          @Override
          public void accept(List<RecordFleakData> events) {
            kafkaSinkCommand.writeToSink(
                events, "test_user", kafkaSinkCommand.getExecutionContext());
          }
        };
    KafkaSourceCommand kafkaSourceCommand = createCommand(inputTopic, null);

    List<String> firstBatch = sourceToSinkMessages(1);
    List<String> secondBatch = sourceToSinkMessages(2);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (KafkaConsumer<byte[], byte[]> outputConsumer = createOutputConsumer(outputTopic)) {
      sendMessages(inputTopic, firstBatch);
      Future<?> future =
          executor.submit(
              () -> {
                kafkaSourceCommand.initialize(new MetricClientProvider.NoopMetricClientProvider());
                kafkaSourceCommand.execute("test_user", sinkAcceptor);
                return null;
              });
      try {
        List<Map<String, Object>> received =
            new ArrayList<>(pollValues(outputConsumer, firstBatch.size()));
        sendMessages(inputTopic, secondBatch);
        received.addAll(pollValues(outputConsumer, secondBatch.size()));

        List<Map<String, Object>> expected =
            Stream.concat(firstBatch.stream(), secondBatch.stream())
                .map(m -> fromJsonString(m, new TypeReference<Map<String, Object>>() {}))
                .toList();
        assertEquals(expected, received);
      } finally {
        future.cancel(true);
      }
    } finally {
      executor.shutdownNow();
      try {
        if (executor.awaitTermination(5, TimeUnit.SECONDS)) {
          kafkaSourceCommand.terminate();
        }
      } finally {
        kafkaSinkCommand.terminate();
      }
    }
  }

  // A source configured with decoding alone: good messages decode, a tombstone gives nothing, and a
  // bad message reaches the DLQ with its own text while the source goes on.
  @Test
  public void testDecodingDeadLettersABadMessage() throws Exception {
    String topic = "decoding_topic";
    adminClient
        .createTopics(Collections.singleton(new NewTopic(topic, 1, (short) 1)))
        .all()
        .get(30, TimeUnit.SECONDS);
    byte[] bad = "not json".getBytes(StandardCharsets.UTF_8);
    producer.send(new ProducerRecord<>(topic, null, "{\"id\":1}".getBytes(StandardCharsets.UTF_8)));
    producer.send(new ProducerRecord<>(topic, "k".getBytes(StandardCharsets.UTF_8), null));
    producer.send(new ProducerRecord<>(topic, null, bad));
    producer.send(new ProducerRecord<>(topic, null, "{\"id\":2}".getBytes(StandardCharsets.UTF_8)));
    producer.flush();

    JobContext jobContext = TestUtils.buildJobContext(new HashMap<>());
    jobContext.setDlqConfig(JobContext.S3DlqConfig.builder().build());
    KafkaSourceCommand command =
        new KafkaSourceCommandFactory().createCommand("my_node", jobContext);
    KafkaSourceDto.Config config =
        KafkaSourceDto.Config.builder()
            .broker(KAFKA_CONTAINER.getBootstrapServers())
            .topic(topic)
            .decoding(
                new DecodingConfig(List.of(), new JsonFormatConfig(JsonFormatConfig.Mode.OBJECT)))
            .groupId("test-group-" + System.currentTimeMillis())
            .properties(Map.of("auto.offset.reset", "earliest"))
            .build();
    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));
    DlqWriter dlqWriter = mock(DlqWriter.class);
    try (var dlqFactory = mockStatic(DlqWriterFactory.class)) {
      dlqFactory
          .when(
              () ->
                  DlqWriterFactory.createDlqWriter(
                      eq(jobContext.getDlqConfig()), isNull(), any(), any()))
          .thenReturn(dlqWriter);
      command.initialize(new MetricClientProvider.NoopMetricClientProvider());
    }

    TestSourceEventAcceptor acceptor = new TestSourceEventAcceptor();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      executor.submit(
          () -> {
            try (var dlqFactory = mockStatic(DlqWriterFactory.class)) {
              dlqFactory
                  .when(() -> DlqWriterFactory.createSampleWriter(jobContext.getDlqConfig(), null))
                  .thenReturn(mock(DlqWriter.class));
              command.execute("test_user", acceptor);
            }
            return null;
          });
      long deadline = System.currentTimeMillis() + 30_000;
      while (acceptor.getReceivedEvents().size() < 2 && System.currentTimeMillis() < deadline) {
        Thread.sleep(200);
      }
      command.requestStop();

      assertEquals(
          List.of(1L, 2L),
          acceptor.getReceivedEvents().stream().map(event -> event.unwrap().get("id")).toList());
      ArgumentCaptor<SerializedEvent> value = ArgumentCaptor.forClass(SerializedEvent.class);
      ArgumentCaptor<String> text = ArgumentCaptor.forClass(String.class);
      verify(dlqWriter).writeToDlq(anyLong(), value.capture(), text.capture(), eq("my_node"));
      assertEquals(
          new SerializedEvent(null, bad, Map.of()).toString(), value.getValue().toString());
      List<String> lines = text.getValue().lines().toList();
      assertEquals(
          List.of(
              "MALFORMED json message: JsonParseException",
              "Action: check that the message is json as the source's decoding"
                  + " says, and that its compression is set when the message is compressed, or fix"
                  + " the producer that wrote it; the DLQ value is the message as received, so it"
                  + " can be sent again",
              "com.fasterxml.jackson.core.JsonParseException",
              "bytes 0-8"),
          List.of(lines.get(0), lines.get(1), lines.get(2).split(":")[0], lines.getLast()));
    } finally {
      executor.shutdownNow();
      //noinspection ResultOfMethodCallIgnored
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  public void aPausedSourceHandsItsPartitionsToASiblingAndResumesFromTheCommittedOffset()
      throws Exception {
    String topic = "pause_topic_" + System.currentTimeMillis();
    adminClient
        .createTopics(List.of(new NewTopic(topic, 2, (short) 1)))
        .all()
        .get(30, TimeUnit.SECONDS);
    String groupId = "pause-group-" + System.currentTimeMillis();
    Map<String, String> properties = Map.of("auto.offset.reset", "earliest");
    KafkaSourceCommand first = createCommand(topic, properties, groupId);
    KafkaSourceCommand sibling = createCommand(topic, properties, groupId);
    TestSourceEventAcceptor firstEvents = new TestSourceEventAcceptor();
    TestSourceEventAcceptor siblingEvents = new TestSourceEventAcceptor();
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<?> firstRun = executor.submit(() -> run(first, firstEvents));
      sendMessages(topic, idMessages(1, 10));
      awaitCondition(() -> firstEvents.getReceivedEvents().size() == 10);

      first.requestPause();
      awaitCondition(first::isPaused);
      Future<?> siblingRun = executor.submit(() -> run(sibling, siblingEvents));
      sendMessages(topic, idMessages(11, 20));
      awaitCondition(() -> siblingEvents.getReceivedEvents().size() >= 10);
      assertEquals(rangeIds(11, 20), sortedIds(siblingEvents));
      assertEquals(10, firstEvents.getReceivedEvents().size());

      sibling.requestPause();
      awaitCondition(sibling::isPaused);
      sibling.requestStop();
      siblingRun.get(30, TimeUnit.SECONDS);

      first.requestResume();
      sendMessages(topic, idMessages(21, 25));
      awaitCondition(() -> firstEvents.getReceivedEvents().size() >= 15);
      Thread.sleep(1000);
      List<Long> expected = new ArrayList<>(rangeIds(1, 10));
      expected.addAll(rangeIds(21, 25));
      assertEquals(expected, sortedIds(firstEvents));

      first.requestStop();
      firstRun.get(30, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
      //noinspection ResultOfMethodCallIgnored
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  private static Void run(KafkaSourceCommand command, SourceEventAcceptor acceptor)
      throws Exception {
    command.initialize(new MetricClientProvider.NoopMetricClientProvider());
    command.execute("test_user", acceptor);
    return null;
  }

  private static List<String> idMessages(int from, int to) {
    return IntStream.rangeClosed(from, to).mapToObj(id -> "{\"id\":%d}".formatted(id)).toList();
  }

  private static List<Long> rangeIds(int from, int to) {
    return IntStream.rangeClosed(from, to).mapToObj(id -> (long) id).toList();
  }

  private static List<Long> sortedIds(TestSourceEventAcceptor events) {
    synchronized (events.getReceivedEvents()) {
      return events.getReceivedEvents().stream()
          .map(event -> ((Number) event.unwrap().get("id")).longValue())
          .sorted()
          .toList();
    }
  }

  private static void awaitCondition(java.util.function.BooleanSupplier condition)
      throws InterruptedException {
    long deadline = System.currentTimeMillis() + 60_000;
    while (!condition.getAsBoolean()) {
      assertTrue(System.currentTimeMillis() < deadline, "timed out");
      Thread.sleep(100);
    }
  }

  private static List<String> sourceToSinkMessages(int batch) {
    return IntStream.rangeClosed(1, 3)
        .mapToObj(id -> "{\"id\":%d,\"value\":\"test%d\",\"batch\":%d}".formatted(id, id, batch))
        .toList();
  }

  private static void sendMessages(String topic, List<String> messages) {
    messages.forEach(
        message ->
            producer.send(
                new ProducerRecord<>(topic, null, message.getBytes(StandardCharsets.UTF_8))));
    producer.flush();
  }

  private static KafkaConsumer<byte[], byte[]> createOutputConsumer(String topic) {
    Properties consumerProps = new Properties();
    consumerProps.put(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_CONTAINER.getBootstrapServers());
    consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "output-verifier-" + topic);
    consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    consumerProps.put(
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    consumerProps.put(
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerProps);
    consumer.subscribe(List.of(topic));
    return consumer;
  }

  private static List<Map<String, Object>> pollValues(
      KafkaConsumer<byte[], byte[]> consumer, int count) {
    List<Map<String, Object>> values = new ArrayList<>();
    long deadline = System.currentTimeMillis() + 30_000;
    while (values.size() < count && System.currentTimeMillis() < deadline) {
      consumer
          .poll(Duration.ofMillis(500))
          .forEach(
              r ->
                  values.add(
                      fromJsonString(
                          new String(r.value(), StandardCharsets.UTF_8),
                          new TypeReference<Map<String, Object>>() {})));
    }
    return values;
  }

  private static KafkaSourceCommand createCommand(String topic, Map<String, String> properties) {
    return createCommand(topic, properties, "test-group-" + System.currentTimeMillis());
  }

  private static KafkaSourceCommand createCommand(
      String topic, Map<String, String> properties, String groupId) {
    KafkaSourceCommand kafkaSourceCommand =
        new KafkaSourceCommandFactory().createCommand("my_node", TestUtils.JOB_CONTEXT);
    KafkaSourceDto.Config config =
        KafkaSourceDto.Config.builder()
            .broker(KAFKA_CONTAINER.getBootstrapServers())
            .topic(topic)
            .decoding(Decodings.autoCompression(Decodings.JSON_OBJECT))
            .groupId(groupId)
            .properties(properties)
            .build();
    kafkaSourceCommand.parseAndValidateArg(
        OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));
    return kafkaSourceCommand;
  }

  private void sendTestMessages(int batchCount) {
    // Sample JSON messages for testing
    String[] testMessages = {
      "{\"id\":1,\"value\":\"test1\",\"timestamp\":\"2024-09-24T10:00:00Z\", \"batch\": "
          + batchCount
          + "}",
      "{\"id\":2,\"value\":\"test2\",\"timestamp\":\"2024-09-24T10:01:00Z\", \"batch\": "
          + batchCount
          + "}",
      "{\"id\":3,\"value\":\"test3\",\"timestamp\":\"2024-09-24T10:02:00Z\", \"batch\": "
          + batchCount
          + "}"
    };

    // Send messages to Kafka; the second message of each batch after the first is gzipped, so
    // the topic mixes compressed and plain payloads the way a collector-fed topic can.
    for (int index = 0; index < testMessages.length; index++) {
      byte[] payload = testMessages[index].getBytes(StandardCharsets.UTF_8);
      if (batchCount > 1 && index == 1) {
        payload = gzip(payload);
      }
      producer.send(new ProducerRecord<>(TOPIC_NAME, null, payload));
    }
    producer.flush();
  }

  private static byte[] gzip(byte[] payload) {
    var compressed = new java.io.ByteArrayOutputStream();
    try (var gzip = new java.util.zip.GZIPOutputStream(compressed)) {
      gzip.write(payload);
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    return compressed.toByteArray();
  }

  @Getter
  public static class TestSourceEventAcceptor implements SourceEventAcceptor {
    private final List<RecordFleakData> receivedEvents =
        Collections.synchronizedList(new ArrayList<>());

    @Override
    public void terminate() {}

    @Override
    public void accept(List<RecordFleakData> recordFleakData) {
      receivedEvents.addAll(recordFleakData);
    }
  }
}
