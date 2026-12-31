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

import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition.DagNode;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.S3Client;

/** A record rejected in a buffered sink's timed write reaches the DLQ as its source message. */
class BufferedSinkRejectedRecordDlqTest extends RejectedRecordDlqTestSupport {

  private static final String BAD = "order-001";
  private static final Map<String, Object> SCHEMA =
      Map.of(
          "type",
          "record",
          "name",
          "Event",
          "fields",
          List.of(
              Map.of("name", "id", "type", List.of("null", "string")),
              Map.of("name", "amount", "type", List.of("null", "long"))));

  @Test
  void s3Sink() throws Exception {
    String output = "output-" + testId;
    try (S3Client s3 = s3()) {
      s3.createBucket(b -> b.bucket(output));
      run(
          "s3sink",
          Map.of(
              "regionStr",
              REGION,
              "bucketName",
              output,
              "keyName",
              "events",
              "credentialId",
              CREDENTIAL,
              "s3EndpointOverride",
              store.getS3URL(),
              "encoding",
              Map.of("format", Map.of("type", "parquet", "schema", SCHEMA))),
          Map.of("username", store.getUserName(), "password", store.getPassword()));

      Queue<String> delivered = new ConcurrentLinkedQueue<>();
      for (var object : s3.listObjectsV2(b -> b.bucket(output)).contents()) {
        delivered.addAll(
            FakeDatabricksWorkspace.idsInParquet(
                s3.getObjectAsBytes(b -> b.bucket(output).key(object.key())).asByteArray()));
      }
      assertOnlyTheBadRecordIsDeadLettered(delivered);
    }
  }

  @Test
  void databricksSink() throws Exception {
    try (FakeDatabricksWorkspace workspace = new FakeDatabricksWorkspace()) {
      run(
          "databrickssink",
          Map.of(
              "databricksCredentialId",
              CREDENTIAL,
              "volumePath",
              "/Volumes/main/test/staging",
              "tableName",
              FakeDatabricksWorkspace.TABLE,
              "warehouseId",
              "warehouse",
              "avroSchema",
              SCHEMA),
          workspace.credential());

      assertOnlyTheBadRecordIsDeadLettered(workspace.rows);
    }
  }

  @Test
  void splunkHecSink() throws Exception {
    Queue<String> indexed = new ConcurrentLinkedQueue<>();
    try (FakeDestination splunk = splunkRefusingTheBadEvent(indexed)) {
      run("splunkhecsink", splunkConfig(splunk), Map.of("key", "test-token"));

      assertOnlyTheBadRecordIsDeadLettered(indexed);
    }
  }

  @Test
  void aSourceWithoutCommitsThatEndsWithAPartialBatch() throws Exception {
    Queue<String> indexed = new ConcurrentLinkedQueue<>();
    try (FakeDestination splunk = splunkRefusingTheBadEvent(indexed)) {
      Map<String, Object> config = new HashMap<>(splunkConfig(splunk));
      config.put("batchSize", 500);
      config.put("flushIntervalMillis", 60_000);
      runSearchToEnd(
          List.copyOf(messages().values()),
          Map.of("key", "test-token"),
          DagNode.builder()
              .id("sink")
              .commandName("splunkhecsink")
              .config(config)
              .outputs(List.of())
              .build());

      List<StoredDeadLetter> deadLetters = deadLetters();
      assertEquals(List.of("order-000", "order-002"), List.copyOf(new TreeSet<>(indexed)));
      assertEquals(1, deadLetters.size(), deadLetters::toString);
      assertTrue(deadLetters.getFirst().value().contains(BAD));
      assertEquals("sink", deadLetters.getFirst().nodeId());
    }
  }

  /** The rejected record shares its input with a sampled one, whose release completes the batch. */
  @Test
  void aRecordOfAnInputWhoseSampledRecordIsReleasedLater() throws Exception {
    Queue<String> indexed = new ConcurrentLinkedQueue<>();
    try (FakeDestination splunk = splunkRefusingTheBadEvent(indexed)) {
      Map<String, Object> config = new HashMap<>(splunkConfig(splunk));
      config.put("batchSize", 2);
      config.put("flushIntervalMillis", 60_000);
      DagNode sink =
          DagNode.builder()
              .id("sink")
              .commandName("splunkhecsink")
              .config(config)
              .outputs(List.of())
              .build();
      DagNode unnest =
          DagNode.builder()
              .id("unnest")
              .commandName("eval")
              .config(Map.of("expression", "$.orders"))
              .outputs(List.of("sample"))
              .build();
      DagNode sample =
          DagNode.builder()
              .id("sample")
              .commandName("sample")
              .config(
                  Map.of(
                      "rules",
                      List.of(Map.of("condition", "$.id != '" + BAD + "'", "sampleRate", 2))))
              .outputs(List.of("sink"))
              .build();
      runSearchToEnd(
          List.of(
              "{\"name\":\"first\",\"orders\":[{\"id\":\"" + BAD + "\"},{\"id\":\"order-000\"}]}",
              "{\"name\":\"second\",\"orders\":[{\"id\":\"order-000\"}]}"),
          Map.of("key", "test-token"),
          unnest,
          sample,
          sink);

      List<StoredDeadLetter> deadLetters = deadLetters();
      assertEquals(List.of("order-000"), List.copyOf(indexed));
      assertEquals(1, deadLetters.size(), deadLetters::toString);
      assertTrue(deadLetters.getFirst().value().contains("first"));
    }
  }

  private static Map<String, Object> splunkConfig(FakeDestination splunk) {
    return Map.of(
        "hecUrl",
        splunk.url() + "/services/collector/event",
        "credentialId",
        CREDENTIAL,
        "encoding",
        Map.of("format", Map.of("type", "json", "mode", "object")));
  }

  private static FakeDestination splunkRefusingTheBadEvent(Queue<String> indexed) throws Exception {
    return new FakeDestination(
        request -> {
          List<String> ids = FakeDestination.idsIn(request.text());
          if (ids.contains(BAD)) {
            // HEC indexes the events ahead of the one it refuses
            indexed.addAll(ids.subList(0, ids.indexOf(BAD)));
            return new FakeDestination.Response(
                400,
                "{\"text\":\"Invalid data format\",\"code\":6,\"invalid-event-number\":"
                    + ids.indexOf(BAD)
                    + "}");
          }
          indexed.addAll(ids);
          return new FakeDestination.Response(200, "{\"text\":\"Success\",\"code\":0}");
        });
  }

  private void run(String command, Map<String, Object> config, Map<String, String> credential)
      throws Exception {
    Map<String, Object> timed = new HashMap<>(config);
    timed.put("batchSize", 1_000);
    timed.put("flushIntervalMillis", 2_000);
    runUntilCommitted(
        DagNode.builder().id("sink").commandName(command).config(timed).outputs(List.of()).build(),
        credential,
        messages());
  }

  private static Map<String, String> messages() {
    Map<String, String> messages = new LinkedHashMap<>();
    messages.put("order-000", "{\"id\": \"order-000\", \"amount\": 1}");
    // Spaces of its own, so the dead letter is the message and not a record encoded again
    messages.put(BAD, "{ \"id\": \"" + BAD + "\",  \"amount\": \"many\" }");
    messages.put("order-002", "{\"id\": \"order-002\", \"amount\": 3}");
    return messages;
  }

  private void assertOnlyTheBadRecordIsDeadLettered(Collection<String> delivered) throws Exception {
    List<StoredDeadLetter> deadLetters = deadLetters();
    assertEquals(
        List.of(List.of("order-000", "order-002"), List.of(messages().get(BAD)), 1L),
        List.of(
            List.copyOf(new TreeSet<>(delivered)),
            deadLetters.stream().map(StoredDeadLetter::value).toList(),
            sinkErrors.get()));
    assertEquals(
        List.of(BAD, "sink"),
        List.of(deadLetters.getFirst().key(), deadLetters.getFirst().nodeId()));
    assertTrue(!deadLetters.getFirst().errorMessage().isBlank());
  }
}
