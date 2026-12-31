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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

class SimpleSourceCommandCommitTest {

  @Mock private MetricClientProvider metricClientProvider;
  @Mock private SourceEventAcceptor sourceEventAcceptor;
  @Mock private DlqWriter dlqWriter;
  @Mock private RawDataEncoder<SerializedEvent> encoder;
  @Mock private RawDataConverter<SerializedEvent> converter;

  private AtomicInteger commitCount;
  private Fetcher.Committer mockCommitter;

  @BeforeEach
  void setUp() {
    MockitoAnnotations.openMocks(this);
    commitCount = new AtomicInteger(0);
    mockCommitter = () -> commitCount.incrementAndGet();
  }

  @Test
  void testPerRecordCommitStrategy() throws Exception {
    System.out.println("Starting testPerRecordCommitStrategy");
    TestSourceCommand command = new TestSourceCommand();
    List<SerializedEvent> testData = createTestData(5);

    command.testProcessFetchedData(testData, PerRecordCommitStrategy.INSTANCE);

    // Should commit after each record (5 commits)
    System.out.println("Expected: 5 commits, Actual: " + commitCount.get());
    assertEquals(5, commitCount.get(), "Per-record strategy should commit after each record");
  }

  @Test
  void testBatchCommitStrategy() throws Exception {
    System.out.println("Starting testBatchCommitStrategy");
    TestSourceCommand command = new TestSourceCommand();
    List<SerializedEvent> testData = createTestData(7);

    command.testProcessFetchedData(testData, BatchCommitStrategy.ofBatchSize(3));

    // Should commit after 3 records, then after 3 more records, then final commit for remaining 1
    System.out.println("Expected: 3 commits, Actual: " + commitCount.get());
    assertEquals(
        3, commitCount.get(), "Batch strategy should commit every 3 records plus final commit");
  }

  @Test
  void testNoCommitStrategy() throws Exception {
    System.out.println("Starting testNoCommitStrategy");
    TestSourceCommand command = new TestSourceCommand();
    List<SerializedEvent> testData = createTestData(5);

    command.testProcessFetchedData(testData, NoCommitStrategy.INSTANCE);

    // Should never commit
    System.out.println("Expected: 0 commits, Actual: " + commitCount.get());
    assertEquals(0, commitCount.get(), "No-commit strategy should never commit");
  }

  @Test
  void testAcceptorConfirmsDeliveryBeforeEachCommit() throws Exception {
    List<String> calls = new ArrayList<>();
    sourceEventAcceptor = recordingAcceptor(calls, null);
    mockCommitter = () -> calls.add("commit");
    TestSourceCommand command = new TestSourceCommand();

    command.testProcessFetchedData(createTestData(7), BatchCommitStrategy.ofBatchSize(3));

    assertEquals(
        List.of(
            "accept",
            "accept",
            "accept",
            "beforeCommit",
            "commit",
            "accept",
            "accept",
            "accept",
            "beforeCommit",
            "commit",
            "accept",
            "beforeCommit",
            "commit"),
        calls);
  }

  @Test
  void testFailedDeliveryConfirmationStopsWithoutCommitting() {
    List<String> calls = new ArrayList<>();
    IllegalStateException unconfirmed = new IllegalStateException("records not acknowledged");
    sourceEventAcceptor = recordingAcceptor(calls, unconfirmed);
    TestSourceCommand command = new TestSourceCommand();

    InvocationTargetException thrown =
        assertThrows(
            InvocationTargetException.class,
            () ->
                command.testProcessFetchedData(
                    createTestData(5), BatchCommitStrategy.ofBatchSize(3)));

    assertEquals(unconfirmed, thrown.getCause());
    assertEquals(0, commitCount.get());
    assertEquals(List.of("accept", "accept", "accept", "beforeCommit"), calls);
    verify(dlqWriter, never()).writeToDlq(anyLong(), any(), anyString(), anyString());
  }

  @Test
  void aRecordWhoseOutputASinkRejectedAfterHandoverIsDeadLetteredBeforeTheCommit()
      throws Exception {
    List<String> calls = new ArrayList<>();
    List<List<RecordFleakData>> accepted = new ArrayList<>();
    sourceEventAcceptor =
        new SourceEventAcceptor() {
          @Override
          public void accept(List<RecordFleakData> records) {
            accepted.add(records);
          }

          @Override
          public void beforeCommit() {
            calls.add("beforeCommit");
          }

          @Override
          public List<RejectedInput> takeRejectedInputs() {
            if (accepted.size() != 3) {
              return List.of();
            }
            // two records of the second input were rejected, and one of an input not handed over
            return List.of(
                new RejectedInput(
                    accepted.get(1), null, "sink", "Kafka send failed (MESSAGE_TOO_LARGE)"),
                new RejectedInput(
                    accepted.get(1), null, "sink", "Kafka send failed (INVALID_RECORD)"),
                new RejectedInput(List.of(), null, "sink", "Kafka send failed (INVALID_RECORD)"));
          }

          @Override
          public void terminate() {}
        };
    mockCommitter = () -> calls.add("commit");
    List<SerializedEvent> testData = createTestData(4);
    when(encoder.serialize(any())).thenAnswer(invocation -> invocation.getArgument(0));
    doAnswer(
            invocation -> {
              calls.add("deadLetter " + new String(testData.get(1).value()));
              return null;
            })
        .when(dlqWriter)
        .writeToDlq(
            anyLong(),
            same(testData.get(1)),
            eq("Kafka send failed (MESSAGE_TOO_LARGE)"),
            eq("sink"));
    doAnswer(invocation -> calls.add("flushDeadLetters")).when(dlqWriter).flush();

    new TestSourceCommand().testProcessFetchedData(testData, BatchCommitStrategy.ofBatchSize(3));

    assertEquals(
        List.of(
            "flushDeadLetters",
            "beforeCommit",
            "deadLetter test1",
            "flushDeadLetters",
            "commit",
            "flushDeadLetters",
            "beforeCommit",
            "commit"),
        calls);
    verify(dlqWriter, times(1)).writeToDlq(anyLong(), any(), anyString(), anyString());
  }

  @Test
  void aSourceThatNeverCommitsStillTakesRejectedInputsSoTheyDoNotPileUp() throws Exception {
    new TestSourceCommand().testProcessFetchedData(createTestData(2), NoCommitStrategy.INSTANCE);

    verify(sourceEventAcceptor).takeKnownRejectedInputs();
    verify(dlqWriter, never()).writeToDlq(anyLong(), any(), anyString(), anyString());
  }

  @Test
  void aFetchThatIsNotCommittedStillTakesRejectedInputsSoTheyDoNotPileUp() throws Exception {
    committedThrough(2, BatchCommitStrategy.ofBatchSize(1), 1, 2);

    verify(sourceEventAcceptor).takeKnownRejectedInputs();
    verify(dlqWriter, times(2)).writeToDlq(anyLong(), any(), anyString(), anyString());
  }

  @Test
  void testCommitCoversOnlyRecordsHandedOverSoFar() throws Exception {
    List<Integer> committedThrough = new ArrayList<>();
    mockCommitter =
        new Fetcher.Committer() {
          @Override
          public void commit() {
            throw new AssertionError("expected a bounded commit");
          }

          @Override
          public void commitThrough(int handledRecords) {
            committedThrough.add(handledRecords);
          }
        };
    AtomicInteger accepted = new AtomicInteger();
    doAnswer(
            invocation -> {
              if (accepted.incrementAndGet() == 2) {
                throw new IllegalStateException("downstream failure");
              }
              return null;
            })
        .when(sourceEventAcceptor)
        .accept(any());
    TestSourceCommand command = new TestSourceCommand();

    command.testProcessFetchedData(createTestData(8), BatchCommitStrategy.ofBatchSize(3));

    // the second record went to the DLQ, so it is handled but not counted toward the batch size
    assertEquals(List.of(4, 7, 8), committedThrough);
  }

  @Test
  void theFinalCommitCoversFailedRecordsAfterTheLastCommitPoint() throws Exception {
    assertEquals(List.of(2, 4), committedThrough(4, BatchCommitStrategy.ofBatchSize(2), 3, 4));
  }

  @Test
  void perRecordCommitsAFailedTailWhenTheFetchEnds() throws Exception {
    assertEquals(List.of(1, 2, 4), committedThrough(4, PerRecordCommitStrategy.INSTANCE, 3, 4));
  }

  @Test
  void aFetchInWhichEveryRecordFailsIsNotCommitted() throws Exception {
    assertEquals(List.of(), committedThrough(3, BatchCommitStrategy.ofBatchSize(1), 1, 2, 3));
  }

  @Test
  void noCommitStrategyNeverCommitsAFailedTail() throws Exception {
    assertEquals(List.of(), committedThrough(3, NoCommitStrategy.INSTANCE, 3));
  }

  private List<Integer> committedThrough(int records, CommitStrategy strategy, Integer... failing)
      throws Exception {
    List<Integer> committed = new ArrayList<>();
    mockCommitter =
        new Fetcher.Committer() {
          @Override
          public void commit() {
            throw new AssertionError("expected a bounded commit");
          }

          @Override
          public void commitThrough(int handledRecords) {
            committed.add(handledRecords);
          }
        };
    List<Integer> failingRecords = List.of(failing);
    AtomicInteger accepted = new AtomicInteger();
    doAnswer(
            invocation -> {
              if (failingRecords.contains(accepted.incrementAndGet())) {
                throw new IllegalStateException("downstream failure");
              }
              return null;
            })
        .when(sourceEventAcceptor)
        .accept(any());

    new TestSourceCommand().testProcessFetchedData(createTestData(records), strategy);

    return committed;
  }

  private static SourceEventAcceptor recordingAcceptor(
      List<String> calls, RuntimeException beforeCommitFailure) {
    return new SourceEventAcceptor() {
      @Override
      public void accept(List<RecordFleakData> records) {
        calls.add("accept");
      }

      @Override
      public void beforeCommit() {
        calls.add("beforeCommit");
        if (beforeCommitFailure != null) {
          throw beforeCommitFailure;
        }
      }

      @Override
      public void terminate() {}
    };
  }

  private List<SerializedEvent> createTestData(int count) {
    SerializedEvent[] events = new SerializedEvent[count];
    for (int i = 0; i < count; i++) {
      events[i] = new SerializedEvent(null, ("test" + i).getBytes(), null);
    }
    return Arrays.asList(events);
  }

  private class TestSourceCommand extends SimpleSourceCommand<SerializedEvent> {

    public TestSourceCommand() {
      super("test", null, null, null);
    }

    @Override
    public SourceType sourceType() {
      return SourceType.STREAMING;
    }

    @Override
    public String commandName() {
      return "test-source";
    }

    @Override
    protected SourceExecutionContext<SerializedEvent> createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      return new SourceExecutionContext<>(null, converter, encoder, null, null, null, dlqWriter);
    }

    public void testProcessFetchedData(List<SerializedEvent> testData, CommitStrategy strategy)
        throws Exception {
      // Mock converter to return successful results
      when(converter.convert(any(), any()))
          .thenAnswer(
              invocation -> {
                SerializedEvent event = invocation.getArgument(0);
                return ConvertedResult.success(Arrays.asList(mock(RecordFleakData.class)), event);
              });

      List<ConvertedResult<SerializedEvent>> convertedResults =
          testData.stream().map(data -> converter.convert(data, null)).toList();

      // Use reflection to call the private processFetchedData method
      Method method =
          SimpleSourceCommand.class.getDeclaredMethod(
              "processFetchedData",
              List.class,
              SourceEventAcceptor.class,
              Fetcher.Committer.class,
              DlqWriter.class,
              RawDataEncoder.class,
              CommitStrategy.class);
      method.setAccessible(true);

      method.invoke(
          this, convertedResults, sourceEventAcceptor, mockCommitter, dlqWriter, encoder, strategy);
    }
  }
}
