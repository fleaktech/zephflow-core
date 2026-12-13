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
package io.fleak.zephflow.lib.commands.fssource;

import static io.fleak.zephflow.lib.utils.MiscUtils.*;
import static org.junit.jupiter.api.Assertions.*;

import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.FleakGauge;
import io.fleak.zephflow.api.metric.FleakStopWatch;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.commands.fssource.api.FsBackendRegistry;
import io.fleak.zephflow.lib.commands.fssource.backend.local.LocalFsBackend;
import io.fleak.zephflow.lib.commands.fssource.checkpoint.CheckpointClient;
import io.fleak.zephflow.lib.deadletter.DeadLetter;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A malformed record must not cost the whole file: the records that parse are emitted, and the ones
 * that don't are counted and quarantined instead of vanishing into a log line.
 */
class FsSourceCommandDeserErrorTest {

  private final List<DeadLetter> deadLetters = new ArrayList<>();
  private final Map<String, AtomicLong> counters = new HashMap<>();

  @BeforeEach
  void registerBackend() {
    FsBackendRegistry.unregister("file");
    FsBackendRegistry.register(new LocalFsBackend());
  }

  @AfterEach
  void cleanup() {
    FsBackendRegistry.unregister("file");
  }

  /** Two well-formed lines, one truncated line, one more well-formed line. */
  private static final String PAYLOAD =
      """
      {"device_id":"sensor-119","value":69.4}
      {"device_id":"sensor-102","value":62.7}
      {"device_id":"sensor-103","value":73.4
      {"device_id":"sensor-104","value":64.4}
      """;

  private List<RecordFleakData> run(Path tempDir, boolean withDlq) throws Exception {
    Map<String, Object> rawConfig =
        Map.of(
            "backend",
            "file",
            "root",
            tempDir.toUri().toString(),
            "fileNameRegex",
            "evt_(?<ts>\\d+)\\.jsonl",
            "decoding",
            Decodings.autoCompressionConfig(Decodings.JSON_LINES));
    List<RecordFleakData> emitted = new ArrayList<>();
    SourceEventAcceptor out =
        new SourceEventAcceptor() {
          @Override
          public void accept(List<RecordFleakData> records) {
            emitted.addAll(records);
          }

          @Override
          public void terminate() {}
        };

    FsSourceCommand command = new FsSourceCommand("node-1", JobContext.builder().build());
    command.parseAndValidateArg(rawConfig);
    command.initialize(new RecordingMetricClientProvider());
    if (withDlq) {
      // The real writer is built from JobContext.dlqConfig; swap in a capturing one so the test
      // doesn't need a cloud backend.
      ((FsSourceExecutionContext) command.getExecutionContext()).dlqWriter =
          new CapturingDlqWriter();
    }
    command.execute("user", out);
    return emitted;
  }

  @Test
  void badLine_doesNotDiscardTheGoodRecordsInTheSameFile(@TempDir Path tempDir) throws Exception {
    Files.writeString(tempDir.resolve("evt_1.jsonl"), PAYLOAD);

    List<RecordFleakData> emitted = run(tempDir, true);

    assertEquals(
        List.of("sensor-119", "sensor-102", "sensor-104"),
        emitted.stream().map(r -> r.unwrap().get("device_id")).toList());
  }

  @Test
  void badLine_isCountedAndWrittenToTheDlq(@TempDir Path tempDir) throws Exception {
    Files.writeString(tempDir.resolve("evt_1.jsonl"), PAYLOAD);

    run(tempDir, true);

    assertEquals(1, counters.get(METRIC_NAME_INPUT_DESER_ERR_COUNT).get());
    assertEquals(3, counters.get(METRIC_NAME_INPUT_EVENT_COUNT).get());

    String urn = tempDir.resolve("evt_1.jsonl").toUri().toString();
    assertEquals(
        List.of(
            new Entry(
                "{\"device_id\":\"sensor-103\",\"value\":73.4",
                Map.of(METADATA_FS_SOURCE_URN, urn, METADATA_FS_SOURCE_RECORD_INDEX, "3"),
                "MALFORMED json record: JsonEOFException",
                "Action: fix this record where it is written, or the source's decoding if"
                    + " every record fails like this; the value is the record's bytes",
                "file " + urn + ", recordIndex 3, bytes 80-118",
                "node-1")),
        deadLetters.stream().map(Entry::of).toList());
  }

  record Entry(
      String value,
      Map<String, String> metadata,
      String firstLine,
      String action,
      String lastLine,
      String nodeId) {
    static Entry of(DeadLetter deadLetter) {
      List<String> lines = deadLetter.getErrorMessage().lines().toList();
      Map<String, String> metadata = new HashMap<>();
      deadLetter.getMetadata().forEach((k, v) -> metadata.put(k.toString(), v.toString()));
      return new Entry(
          new String(deadLetter.getValue().array(), StandardCharsets.UTF_8),
          metadata,
          lines.getFirst(),
          lines.get(1),
          lines.getLast(),
          deadLetter.getNodeId());
    }
  }

  @Test
  void partiallyBadFile_isCheckpointedSoTheGoodRecordsAreNotReEmitted(@TempDir Path tempDir)
      throws Exception {
    Files.writeString(tempDir.resolve("evt_1.jsonl"), PAYLOAD);

    // In-memory checkpoint client, so a second run in the same process resumes from the first.
    Map<String, Object> rawConfig =
        Map.of(
            "backend",
            "file",
            "root",
            tempDir.toUri().toString(),
            "fileNameRegex",
            "evt_(?<ts>\\d+)\\.jsonl",
            "decoding",
            Decodings.autoCompressionConfig(Decodings.JSON_LINES));
    FsSourceCommand command = new FsSourceCommand("node-1", JobContext.builder().build());
    command.parseAndValidateArg(rawConfig);
    command.initialize(new RecordingMetricClientProvider());
    FsSourceExecutionContext executionContext =
        (FsSourceExecutionContext) command.getExecutionContext();
    executionContext.dlqWriter = new CapturingDlqWriter();

    List<RecordFleakData> firstRun = new ArrayList<>();
    command.execute("user", acceptorInto(firstRun));
    assertEquals(3, firstRun.size());

    List<RecordFleakData> secondRun = new ArrayList<>();
    command.execute("user", acceptorInto(secondRun));
    assertTrue(secondRun.isEmpty(), "a checkpointed file must not be re-read");
  }

  @Test
  void partiallyBadFile_isCheckpointedOnlyAfterItsDeadLettersAreStored(@TempDir Path tempDir)
      throws Exception {
    Files.writeString(tempDir.resolve("evt_1.jsonl"), PAYLOAD);
    FsSourceCommand command = new FsSourceCommand("node-1", JobContext.builder().build());
    command.parseAndValidateArg(
        Map.of(
            "backend",
            "file",
            "root",
            tempDir.toUri().toString(),
            "fileNameRegex",
            "evt_(?<ts>\\d+)\\.jsonl",
            "decoding",
            Decodings.autoCompressionConfig(Decodings.JSON_LINES)));
    command.initialize(new RecordingMetricClientProvider());
    List<String> events = new ArrayList<>();
    FsSourceExecutionContext executionContext =
        (FsSourceExecutionContext) command.getExecutionContext();
    executionContext.dlqWriter =
        new CapturingDlqWriter() {
          @Override
          protected void doWrite(DeadLetter deadLetter) {
            events.add("dead letter buffered");
          }

          @Override
          public void flush() {
            events.add("dlq flushed");
          }
        };
    CheckpointClient checkpoints = new CheckpointClient.InMemCheckpointClient();
    executionContext.checkpointClient =
        new CheckpointClient() {
          @Override
          public void checkpoint(String id, String data) {
            events.add("checkpoint");
            checkpoints.checkpoint(id, data);
          }

          @Override
          public Optional<CheckpointData> loadCheckpoint(String id) {
            return checkpoints.loadCheckpoint(id);
          }
        };

    command.execute("user", acceptorInto(new ArrayList<>()));

    assertEquals(List.of("dead letter buffered", "dlq flushed", "checkpoint"), events);
  }

  @Test
  void whollyUnparseableFileWithNoDlq_isDoneAndTheRunSucceeds(@TempDir Path tempDir)
      throws Exception {
    Files.writeString(tempDir.resolve("evt_1.jsonl"), "not json at all\n");

    FsSourceCommand command = new FsSourceCommand("node-1", JobContext.builder().build());
    command.parseAndValidateArg(
        Map.of(
            "backend",
            "file",
            "root",
            tempDir.toUri().toString(),
            "fileNameRegex",
            "evt_(?<ts>\\d+)\\.jsonl",
            "decoding",
            Decodings.autoCompressionConfig(Decodings.JSON_LINES)));
    command.initialize(new RecordingMetricClientProvider());

    // Without a DLQ, decode failures are counted, logged and dropped; the file is done.
    command.execute("user", acceptorInto(new ArrayList<>()));
    command.execute("user", acceptorInto(new ArrayList<>()));

    assertEquals(1, counters.get(METRIC_NAME_INPUT_DESER_ERR_COUNT).get());
  }

  private static SourceEventAcceptor acceptorInto(List<RecordFleakData> sink) {
    return new SourceEventAcceptor() {
      @Override
      public void accept(List<RecordFleakData> records) {
        sink.addAll(records);
      }

      @Override
      public void terminate() {}
    };
  }

  private class CapturingDlqWriter extends DlqWriter {
    @Override
    protected void doWrite(DeadLetter deadLetter) {
      deadLetters.add(deadLetter);
    }

    @Override
    public void open() {}

    @Override
    public void close() {}
  }

  private class RecordingMetricClientProvider implements MetricClientProvider {
    @Override
    public FleakCounter counter(String name, Map<String, String> tags) {
      AtomicLong count = counters.computeIfAbsent(name, k -> new AtomicLong());
      return new FleakCounter() {
        @Override
        public void increase(Map<String, String> additionalTags) {
          count.incrementAndGet();
        }

        @Override
        public void increase(long n, Map<String, String> additionalTags) {
          count.addAndGet(n);
        }
      };
    }

    @Override
    public <T> FleakGauge<T> gauge(String name, Map<String, String> tags, T monitoredValue) {
      return new MetricClientProvider.NoopMetricClientProvider().gauge(name, tags, monitoredValue);
    }

    @Override
    public FleakStopWatch stopWatch(String name, Map<String, String> tags) {
      return new MetricClientProvider.NoopMetricClientProvider().stopWatch(name, tags);
    }

    @Override
    public void close() {}
  }
}
