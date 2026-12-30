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
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition.DagNode;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** A record the sink's broker rejects after the send returned reaches the DLQ before the commit. */
class KafkaSinkRejectedRecordDlqTest extends RejectedRecordDlqTestSupport {

  private static final String OUTPUT_TOPIC = "rejected_output";
  private static final TopicPartition OUTPUT = new TopicPartition(OUTPUT_TOPIC, 0);

  @BeforeEach
  void createOutput() throws Exception {
    createTopic(
        new NewTopic(OUTPUT_TOPIC, 1, (short) 1).configs(Map.of("max.message.bytes", "1024")));
  }

  @Test
  void theRecordTheBrokerRejectsForItsSizeIsDeadLetteredAndTheOthersAreDelivered()
      throws Exception {
    Map<String, String> messages = new LinkedHashMap<>();
    messages.put("small-1", message("small-1", "x"));
    messages.put("too-large", message("too-large", incompressible(8192)));
    messages.put("small-2", message("small-2", "x"));

    runUntilCommitted(sink(), Map.of(), messages);

    assertEquals(
        List.of(
            List.of("small-1", "small-2"),
            List.of(
                new StoredDeadLetter(
                    "too-large",
                    messages.get("too-large"),
                    "sink",
                    "Kafka send failed (MESSAGE_TOO_LARGE)"))),
        List.of(deliveredKeys(), deadLetters()));
  }

  @Test
  void aSourceWithoutCommitsThatEndsRightAfterTheRejectedRecordDeadLettersItToo() throws Exception {
    String tooLarge = message("too-large", incompressible(8192));
    String page =
        "{\"_scroll_id\":\"s\",\"hits\":{\"hits\":["
            + Stream.of(message("small-1", "x"), tooLarge, message("small-2", "x"))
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
      runToEnd(
          DagNode.builder()
              .id("source")
              .commandName("elasticsearchsource")
              .config(
                  Map.of(
                      "host",
                      "http://127.0.0.1:" + elasticsearch.getAddress().getPort(),
                      "index",
                      "events"))
              .outputs(List.of("sink"))
              .build(),
          sink());
    } finally {
      elasticsearch.stop(0);
    }

    List<StoredDeadLetter> deadLetters = deadLetters();
    assertEquals(List.of("small-1", "small-2"), deliveredKeys());
    assertEquals(1, deadLetters.size(), deadLetters::toString);
    assertTrue(deadLetters.getFirst().value().contains("\"key\":\"too-large\""));
    assertEquals(
        List.of("sink", "Kafka send failed (MESSAGE_TOO_LARGE)"),
        List.of(deadLetters.getFirst().nodeId(), deadLetters.getFirst().errorMessage()));
  }

  /** Each pair is one group, of which the sample keeps either record, picked at random. */
  @Test
  void onlyTheRejectedRecordsASampleKeptAreDeadLettered() throws Exception {
    Map<String, String> messages = new LinkedHashMap<>();
    for (int pair = 10; pair < 40; pair++) {
      messages.put("large-" + pair, message("large-" + pair, incompressible(8192)));
      messages.put("small-" + pair, message("small-" + pair, "x"));
    }
    // An incomplete group, released only at the end of the input
    messages.put("large-last", message("large-last", incompressible(8192)));

    DagNode sample =
        DagNode.builder()
            .id("sample")
            .commandName("sample")
            .config(Map.of("rules", List.of(Map.of("sampleRate", 2))))
            .outputs(List.of("sink"))
            .build();
    runUntilCommitted(List.of(sample, sink()), Map.of(), messages);

    List<String> deadLettered = deadLetters().stream().map(StoredDeadLetter::key).toList();
    List<String> delivered = deliveredKeys();
    assertEquals(
        List.of(),
        deadLettered.stream().filter(key -> !key.startsWith("large-")).toList(),
        "dead-lettered instead of the record the sample kept");
    assertTrue(deadLettered.contains("large-last"), deadLettered::toString);
    assertEquals(
        messages.keySet().stream().map(key -> key.substring(6)).distinct().toList(),
        Stream.concat(deadLettered.stream(), delivered.stream())
            .map(key -> key.substring(6))
            .sorted()
            .toList());
  }

  /** The sink's producer may compress, so a payload over the limit must stay over it. */
  private static String incompressible(int length) {
    return new Random(1)
        .ints(length, 'a', 'z' + 1)
        .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
        .toString();
  }

  private static String message(String key, String payload) {
    return "{\"key\":\"" + key + "\",\"payload\":\"" + payload + "\"}";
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

  private DagNode sink() {
    return DagNode.builder()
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
        .build();
  }
}
