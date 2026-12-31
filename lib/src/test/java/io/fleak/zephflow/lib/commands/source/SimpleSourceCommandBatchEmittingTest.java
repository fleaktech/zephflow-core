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
package io.fleak.zephflow.lib.commands.source;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.NodeExecutionException;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SimpleSourceCommandBatchEmittingTest {

  private static final String NODE_ID = "source";

  /** A DLQ entry as a comparable value; the error text is cut to its first line. */
  record DlqEntry(String key, String value, String errorFirstLine, String nodeId) {}

  private final List<String> events = new ArrayList<>();
  private final List<DlqEntry> dlq = new ArrayList<>();
  private final List<Map<String, String>> dlqMetadata = new ArrayList<>();
  private Fetcher<String> fetcher;
  private DlqWriter dlqWriter;
  private DlqWriter sampleWriter;
  private final List<SerializedEvent> samples = new ArrayList<>();
  private final List<String> sampleNodes = new ArrayList<>();
  private SourceEventAcceptor acceptor;
  private TestSource source;

  /** Emits two batches per fetched record, each one event named after the record. */
  private class TwoBatches implements BatchEmittingConverter<String> {
    @Override
    public void emit(String sourceRecord, SourceExecutionContext<?> context, Emitter emitter) {
      for (int batch = 1; batch <= 2; batch++) {
        if (emitter.stopped()) {
          throw new IllegalStateException("client closed");
        }
        emitter.accept(List.of(record(sourceRecord + "-" + batch)));
      }
    }

    @Override
    public void acknowledge(String sourceRecord) {
      events.add("ack " + sourceRecord);
    }
  }

  /** The body of a converter's emit; the converter built from it records acknowledgements. */
  @FunctionalInterface
  private interface EmitBody {
    void emit(String sourceRecord, BatchEmittingConverter.Emitter emitter);
  }

  private BatchEmittingConverter<String> converter(EmitBody body) {
    return new BatchEmittingConverter<>() {
      @Override
      public void emit(String sourceRecord, SourceExecutionContext<?> context, Emitter emitter) {
        body.emit(sourceRecord, emitter);
      }

      @Override
      public void acknowledge(String sourceRecord) {
        events.add("ack " + sourceRecord);
      }
    };
  }

  @BeforeEach
  void setUp() {
    fetcher = mock();
    when(fetcher.committer()).thenReturn(() -> events.add("commit"));
    dlqWriter = mock(DlqWriter.class);
    doAnswer(
            invocation -> {
              SerializedEvent raw = invocation.getArgument(1);
              String error = invocation.getArgument(2);
              dlqMetadata.add(raw.metadata());
              dlq.add(
                  new DlqEntry(
                      raw.key() == null ? null : new String(raw.key()),
                      new String(raw.value()),
                      error.lines().findFirst().orElse(""),
                      invocation.getArgument(3)));
              return null;
            })
        .when(dlqWriter)
        .writeToDlq(anyLong(), any(), anyString(), anyString());
    sampleWriter = mock(DlqWriter.class);
    doAnswer(
            invocation -> {
              samples.add(invocation.getArgument(1));
              sampleNodes.add(invocation.getArgument(3));
              return null;
            })
        .when(sampleWriter)
        .writeToDlq(anyLong(), any(), anyString(), anyString());
    acceptor = mock(SourceEventAcceptor.class);
    doAnswer(
            invocation -> {
              List<RecordFleakData> batch = invocation.getArgument(0);
              batch.forEach(r -> events.add("accept " + r.unwrap().get("id")));
              return null;
            })
        .when(acceptor)
        .accept(anyList());
  }

  @Test
  void eachRecordIsAcknowledgedAndCommittedAfterItsLastBatchEvenWhenTheFetcherIsExhausted() {
    when(fetcher.fetch()).thenReturn(List.of("a", "b"));
    when(fetcher.isExhausted()).thenReturn(true);

    run(new TwoBatches());

    assertEquals(
        List.of(
            "accept a-1",
            "accept a-2",
            "ack a",
            "commit",
            "accept b-1",
            "accept b-2",
            "ack b",
            "commit"),
        events);
    assertEquals(
        Set.of("{\"id\":\"a-1\"}", "{\"id\":\"a-2\"}", "{\"id\":\"b-1\"}", "{\"id\":\"b-2\"}"),
        sampleValues(0, samples.size()));
    assertEquals(4, samples.size());
    assertEquals(List.of(), dlq);
  }

  private Set<String> sampleValues(int from, int to) {
    Set<String> values = new HashSet<>();
    for (SerializedEvent sample : samples.subList(from, to)) {
      assertNull(sample.metadata());
      values.add(new String(sample.value(), StandardCharsets.UTF_8));
    }
    return values;
  }

  @Test
  void samplesEmittedRecordsNotTheFetchedMessage() {
    when(fetcher.fetch()).thenReturn(List.of("m"));
    when(fetcher.isExhausted()).thenReturn(true);
    RecordFleakData oversized =
        (RecordFleakData) FleakData.wrap(Map.of("id", "big", "s", "\u00e9".repeat(70_000)));
    List<RecordFleakData> first =
        List.of(record("f1"), record("f2"), oversized, record("f3"), record("f4"));
    List<RecordFleakData> second =
        IntStream.rangeClosed(1, 10).mapToObj(i -> record("s" + i)).toList();

    run(
        converter(
            (sourceRecord, emitter) -> {
              emitter.accept(first);
              emitter.accept(second);
            }));

    assertEquals(9, samples.size());
    assertEquals(
        Set.of("{\"id\":\"f1\"}", "{\"id\":\"f2\"}", "{\"id\":\"f3\"}", "{\"id\":\"f4\"}"),
        sampleValues(0, 4));
    Set<String> fromSecond = sampleValues(4, 9);
    assertEquals(5, fromSecond.size());
    Set<String> secondJson = new HashSet<>();
    second.forEach(r -> secondJson.add("{\"id\":\"" + r.unwrap().get("id") + "\"}"));
    assertTrue(secondJson.containsAll(fromSecond), fromSecond.toString());
    assertEquals(List.of(NODE_ID), sampleNodes.stream().distinct().toList());
  }

  @Test
  void aStopBetweenBatchesLeavesTheRecordUnacknowledgedAndTheRestUnhandled() {
    when(fetcher.fetch()).thenReturn(List.of("a", "b"));
    when(fetcher.isExhausted()).thenReturn(true);
    stopAfterFirstBatch();

    run(
        converter(
            (sourceRecord, emitter) -> {
              for (int batch = 1; batch <= 2 && !emitter.stopped(); batch++) {
                emitter.accept(List.of(record(sourceRecord + "-" + batch)));
              }
            }));

    assertEquals(List.of("accept a-1"), events);
    assertEquals(List.of(), dlq);
  }

  @Test
  void aFailureAfterTheStopIsNotDeadLettered() {
    when(fetcher.fetch()).thenReturn(List.of("a", "b"));
    when(fetcher.isExhausted()).thenReturn(true);
    stopAfterFirstBatch();

    run(new TwoBatches());

    assertEquals(List.of("accept a-1"), events);
    assertEquals(List.of(), dlq);
  }

  @Test
  void aTerminatedPipelineStopsTheSourceWithoutDeadLetteringOrCommittingTheRecord() {
    when(fetcher.fetch()).thenReturn(List.of("a", "b", "c"));
    when(fetcher.isExhausted()).thenReturn(true);
    doAnswer(
            invocation -> {
              List<RecordFleakData> batch = invocation.getArgument(0);
              Object id = batch.getFirst().unwrap().get("id");
              events.add("accept " + id);
              if ("b-1".equals(id)) {
                throw new PipelineTerminatedException("Pipeline is terminated");
              }
              return null;
            })
        .when(acceptor)
        .accept(anyList());

    run(new TwoBatches());

    assertEquals(List.of("accept a-1", "accept a-2", "ack a", "commit", "accept b-1"), events);
    assertEquals(List.of(), dlq);
  }

  @Test
  void aStopDuringACommitLeavesTheNextRecordUnhandled() {
    when(fetcher.fetch()).thenReturn(List.of("a", "b"));
    when(fetcher.isExhausted()).thenReturn(true);
    when(fetcher.committer())
        .thenReturn(
            () -> {
              events.add("commit");
              source.terminate();
            });

    run(converter((sourceRecord, emitter) -> emitter.accept(List.of(record(sourceRecord)))));

    assertEquals(List.of("accept a", "ack a", "commit"), events);
  }

  @Test
  void aStopDuringTheFetchLeavesEveryFetchedRecordUnhandled() {
    when(fetcher.fetch())
        .thenAnswer(
            invocation -> {
              source.terminate();
              return List.of("a", "b");
            });

    run(converter((sourceRecord, emitter) -> emitter.accept(List.of(record(sourceRecord)))));

    assertEquals(List.of(), events);
  }

  @Test
  void anExceptionEscapingEmitIsDeadLetteredAndTheRecordAcknowledged() {
    when(fetcher.fetch()).thenReturn(List.of("a", "b"));
    when(fetcher.isExhausted()).thenReturn(true);

    run(
        converter(
            (sourceRecord, emitter) -> {
              if (sourceRecord.equals("a")) {
                throw new IllegalStateException("bug");
              }
              emitter.accept(List.of(record(sourceRecord)));
            }));

    assertEquals(List.of("ack a", "commit", "accept b", "ack b", "commit"), events);
    assertEquals(
        List.of(new DlqEntry(null, "a", "java.lang.IllegalStateException: bug", NODE_ID)), dlq);
    assertEquals(List.of(Map.of("encodedFrom", "a")), dlqMetadata);
  }

  @Test
  void aDeadLetterIsStoredBeforeTheRecordIsCommitted() {
    when(fetcher.fetch()).thenReturn(List.of("a"));
    when(fetcher.isExhausted()).thenReturn(true);
    doAnswer(invocation -> events.add("flush dlq")).when(dlqWriter).flush();

    run(
        converter(
            (sourceRecord, emitter) -> {
              throw new IllegalStateException("bug");
            }));

    assertEquals(List.of("ack a", "flush dlq", "commit", "flush dlq"), events);
  }

  @Test
  void aRecordASinkRejectedAfterItsBatchReturnedIsDeadLetteredAsItsJsonBeforeTheCommit() {
    fetchOneRecordWithAPositionCommitter();
    // a-1 is rejected while a-2 is handed over, a-2 only during the delivery wait
    rejectOnTake(
        batches -> List.of(),
        batches -> List.of(rejected(batches.get(0), batches.get(0).getFirst())),
        batches -> List.of(rejected(batches.get(1), batches.get(1).getFirst())));
    doAnswer(invocation -> events.add("flush dlq " + dlq.size())).when(dlqWriter).flush();

    run(new TwoBatches());

    assertEquals(
        List.of(
            "accept a-1",
            "accept a-2",
            "ack a",
            "flush dlq 1",
            "delivered",
            "flush dlq 2",
            "commit",
            "flush dlq 2"),
        events);
    assertEquals(
        List.of(rejectedEntry("{\"id\":\"a-1\"}"), rejectedEntry("{\"id\":\"a-2\"}")), dlq);
    assertEquals(Arrays.asList(null, null), dlqMetadata);
  }

  @Test
  void aRejectedRecordMadeByANodeBeforeTheSinkPutsItsWholeBatchInTheDlqOnce() {
    fetchOneRecordWithAPositionCommitter();
    rejectOnTake(
        batches -> List.of(rejected(batches.get(0), record("made"))),
        batches ->
            List.of(
                rejected(batches.get(0), record("made")),
                rejected(batches.get(0), record("made"))));

    run(converter((sourceRecord, emitter) -> emitter.accept(List.of(record("r1"), record("r2")))));

    assertEquals(List.of(rejectedEntry("{\"id\":\"r1\"}"), rejectedEntry("{\"id\":\"r2\"}")), dlq);
  }

  @Test
  void theFetchedRecordStandsForARejectedRecordTooLargeForTheDlq() {
    fetchOneRecordWithAPositionCommitter();
    rejectOnTake(batches -> List.of(rejected(batches.get(0), batches.get(0).getFirst())));

    run(
        converter(
            (sourceRecord, emitter) -> emitter.accept(List.of(record("x".repeat(128 * 1024))))));

    assertEquals(
        List.of(
            new DlqEntry(
                null,
                "a",
                "Kafka send failed (MESSAGE_TOO_LARGE); the record's JSON is over 128 KiB, so the"
                    + " notification stands for it",
                "sink")),
        dlq);
    assertEquals(List.of(Map.of("encodedFrom", "a")), dlqMetadata);
  }

  @Test
  void aRecordRejectedWhileALaterFetchedRecordIsEmittedIsTracedToItsOwnFetchedRecord() {
    fetchOneRecordWithAPositionCommitter();
    when(fetcher.fetch()).thenReturn(List.of("a", "b"));
    rejectOnTake(
        batches -> List.of(),
        batches -> List.of(),
        batches -> List.of(rejected(batches.get(0), batches.get(0).getFirst())));

    run(
        converter(
            (sourceRecord, emitter) -> emitter.accept(List.of(record("x".repeat(128 * 1024))))));

    assertEquals(List.of("a"), dlq.stream().map(DlqEntry::value).toList());
  }

  @Test
  void aRejectedRecordTheDlqCannotTakeFailsTheRunWithoutFailingTheNextBatch() {
    fetchOneRecordWithAPositionCommitter();
    rejectOnTake(batches -> List.of(rejected(batches.get(0), batches.get(0).getFirst())));
    doThrow(new IllegalStateException("DLQ unavailable"))
        .when(dlqWriter)
        .writeToDlq(anyLong(), any(), anyString(), anyString());

    assertThrows(IllegalStateException.class, () -> run(new TwoBatches()));

    assertEquals(List.of("accept a-1", "accept a-2", "ack a", "delivered"), events);
  }

  @Test
  void rejectedRecordsAreTakenBetweenBatchesSoTheyDoNotPileUpWhileARecordIsEmitted() {
    when(fetcher.fetch()).thenReturn(List.of("a"));
    when(fetcher.isExhausted()).thenReturn(true);
    when(acceptor.takeKnownRejectedInputs()).thenCallRealMethod();
    when(acceptor.takeRejectedInputs())
        .thenAnswer(
            invocation -> {
              events.add("take");
              return List.of();
            });

    run(new TwoBatches());

    assertEquals(
        List.of("accept a-1", "take", "accept a-2", "take", "ack a", "take", "commit"), events);
  }

  @Test
  void sinksClosedWhileARecordIsEmittedFailItsCommitNotItsBatches() {
    when(fetcher.fetch()).thenReturn(List.of("a"));
    when(fetcher.isExhausted()).thenReturn(true);
    when(acceptor.takeRejectedInputs())
        .thenThrow(
            new DeliveryNotConfirmedException("sink", new IllegalStateException("sink closed")));

    assertThrows(DeliveryNotConfirmedException.class, () -> run(new TwoBatches()));

    assertEquals(List.of("accept a-1", "accept a-2", "ack a"), events);
    assertEquals(List.of(), dlq);
  }

  private void fetchOneRecordWithAPositionCommitter() {
    when(fetcher.fetch()).thenReturn(List.of("a"));
    when(fetcher.isExhausted()).thenReturn(true);
    when(fetcher.committer())
        .thenReturn(
            new Fetcher.PositionCommitter() {
              @Override
              public void commit() {
                throw new AssertionError("expected a position commit");
              }

              @Override
              public Fetcher.Position positionThrough(int handledRecords) {
                return () -> events.add("commit");
              }
            });
    when(acceptor.markDelivery())
        .thenAnswer(
            invocation -> {
              events.add("delivered");
              return DeliveryCheck.DELIVERED;
            });
  }

  /** Answers each take in turn from the batches handed over so far; later takes find nothing. */
  @SafeVarargs
  private void rejectOnTake(
      Function<List<List<RecordFleakData>>, List<SourceEventAcceptor.RejectedInput>>... takes) {
    List<List<RecordFleakData>> batches = new ArrayList<>();
    doAnswer(
            invocation -> {
              List<RecordFleakData> batch = invocation.getArgument(0);
              batches.add(batch);
              batch.forEach(r -> events.add("accept " + r.unwrap().get("id")));
              return null;
            })
        .when(acceptor)
        .accept(anyList());
    AtomicInteger taken = new AtomicInteger();
    when(acceptor.takeKnownRejectedInputs()).thenCallRealMethod();
    when(acceptor.takeRejectedInputs())
        .thenAnswer(
            invocation -> {
              int take = taken.getAndIncrement();
              return take < takes.length ? takes[take].apply(batches) : List.of();
            });
  }

  private static SourceEventAcceptor.RejectedInput rejected(
      List<RecordFleakData> batch, RecordFleakData written) {
    return new SourceEventAcceptor.RejectedInput(
        batch, written, "sink", "Kafka send failed (MESSAGE_TOO_LARGE)");
  }

  private static DlqEntry rejectedEntry(String json) {
    return new DlqEntry(null, json, "Kafka send failed (MESSAGE_TOO_LARGE)", "sink");
  }

  @Test
  void aNodeExecutionExceptionEscapingEmitNamesTheFailingNode() {
    when(fetcher.fetch()).thenReturn(List.of("a"));
    when(fetcher.isExhausted()).thenReturn(true);

    run(
        converter(
            (sourceRecord, emitter) -> {
              throw new NodeExecutionException("eval_1", "eval", "missing field", null);
            }));

    assertEquals(List.of("ack a", "commit"), events);
    assertEquals(
        List.of(
            new DlqEntry(
                null,
                "a",
                "io.fleak.zephflow.lib.commands.NodeExecutionException: missing field",
                "eval_1")),
        dlq);
  }

  @Test
  void aFailedDlqWriteFailsTheRunWithNothingAcknowledged() {
    when(fetcher.fetch()).thenReturn(List.of("a", "b"), List.of("c"));
    // Bounded, so a regression that keeps going fails the assertions instead of looping.
    when(fetcher.isExhausted()).thenReturn(false, true);
    doThrow(new IllegalStateException("dlq closed"))
        .when(dlqWriter)
        .writeToDlq(anyLong(), any(), anyString(), anyString());

    var converter =
        converter(
            (sourceRecord, emitter) -> {
              if (sourceRecord.equals("a")) {
                throw new IllegalStateException("bug");
              }
              emitter.accept(List.of(record(sourceRecord)));
            });

    assertThrows(IllegalStateException.class, () -> run(converter));

    assertEquals(List.of(), events);
    verify(fetcher, times(1)).fetch();
  }

  @Test
  void withoutADlqAFailedRecordIsDroppedAndAcknowledged() {
    when(fetcher.fetch()).thenReturn(List.of("a", "b"));
    when(fetcher.isExhausted()).thenReturn(true);
    dlqWriter = null;

    run(
        converter(
            (sourceRecord, emitter) -> {
              if (sourceRecord.equals("a")) {
                throw new IllegalStateException("bug");
              }
              emitter.accept(List.of(record(sourceRecord)));
            }));

    assertEquals(List.of("ack a", "commit", "accept b", "ack b", "commit"), events);
  }

  @Test
  void theDefaultConvertRefusesToRun() {
    TwoBatches converter = new TwoBatches();
    assertThrows(UnsupportedOperationException.class, () -> converter.convert("a", null));
  }

  @Test
  void aFailedCommitIsLoggedAndTheNextRecordIsHandled() {
    when(fetcher.fetch()).thenReturn(List.of("a", "b"));
    when(fetcher.isExhausted()).thenReturn(true);
    when(fetcher.committer())
        .thenReturn(
            () -> {
              events.add("commit");
              throw new IllegalStateException("commit failed");
            });

    run(new TwoBatches());

    assertEquals(
        List.of(
            "accept a-1",
            "accept a-2",
            "ack a",
            "commit",
            "accept b-1",
            "accept b-2",
            "ack b",
            "commit"),
        events);
    assertEquals(List.of(), dlq);
  }

  @Test
  void aConverterWithoutAcknowledgeIsStillCommitted() {
    when(fetcher.fetch()).thenReturn(List.of("a"));
    when(fetcher.isExhausted()).thenReturn(true);

    run(
        new BatchEmittingConverter<>() {
          @Override
          public void emit(
              String sourceRecord, SourceExecutionContext<?> context, Emitter emitter) {
            emitter.accept(List.of(record(sourceRecord)));
          }
        });

    assertEquals(List.of("accept a", "commit"), events);
  }

  private void stopAfterFirstBatch() {
    doAnswer(
            invocation -> {
              List<RecordFleakData> batch = invocation.getArgument(0);
              events.add("accept " + batch.getFirst().unwrap().get("id"));
              source.terminate();
              return null;
            })
        .when(acceptor)
        .accept(anyList());
  }

  private void run(BatchEmittingConverter<String> converter) {
    RawDataEncoder<String> encoder = SimpleSourceCommandBatchEmittingTest::encoded;
    source =
        new TestSource(
            new SourceExecutionContext<>(
                fetcher, converter, encoder, mock(), mock(), mock(), dlqWriter));
    source.initialize(mock(MetricClientProvider.class));
    source.execute("user", acceptor);
  }

  private static SerializedEvent encoded(String sourceRecord) {
    return new SerializedEvent(null, sourceRecord.getBytes(), Map.of("encodedFrom", sourceRecord));
  }

  private static RecordFleakData record(String id) {
    return (RecordFleakData) FleakData.wrap(Map.of("id", id));
  }

  private class TestSource extends SimpleSourceCommand<String> {
    private final SourceExecutionContext<String> context;

    TestSource(SourceExecutionContext<String> context) {
      super(
          NODE_ID,
          JobContext.builder().dlqConfig(JobContext.S3DlqConfig.builder().build()).build(),
          mock(ConfigParser.class),
          mock(ConfigValidator.class));
      this.context = context;
    }

    @Override
    public String commandName() {
      return "test-source";
    }

    @Override
    public SourceType sourceType() {
      return SourceType.STREAMING;
    }

    @Override
    protected SourceExecutionContext<String> createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      return context;
    }

    @Override
    DlqWriter createSampleWriter(JobContext.DlqConfig dlqConfig, String keyPrefix) {
      return sampleWriter;
    }
  }
}
