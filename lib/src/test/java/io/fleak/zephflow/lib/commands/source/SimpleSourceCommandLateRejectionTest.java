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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.DeliveryNotConfirmedException;
import io.fleak.zephflow.api.RecordsNotDeliveredException;
import io.fleak.zephflow.api.SourceCommand.SourceType;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Rejections a sink reports only after the source's last fetch, for a source without commits. */
@Timeout(60)
class SimpleSourceCommandLateRejectionTest {

  private static final String UNCONVERTIBLE = "unconvertible";

  private final List<String> calls = new CopyOnWriteArrayList<>();
  private final LateSink sink = new LateSink();
  private Duration lastWritesTimeout = Duration.ofMillis(200);
  private RuntimeException fetchFailure;
  private boolean positions;
  private List<String> laterRecords = List.of();

  @Test
  void aRejectionThatArrivesWhileInputIsIdleIsDeadLetteredBeforeTheNextRecord() throws Exception {
    SimpleSourceCommand<String> source = source(false, dlq(), "a", "b");
    Thread loop = Thread.ofPlatform().start(() -> source.execute("user", sink));

    await(() -> sink.accepted.size() == 2);
    sink.reject(0);

    await(() -> calls.contains("dlq a too large"));
    assertFalse(calls.contains("terminate"));
    source.requestStop();
    loop.join();
    assertEquals(1, calls.stream().filter(call -> call.startsWith("dlq a")).count());
  }

  @Test
  void aRejectionOnlyKnownOnceTheLastWritesEndIsDeadLetteredBeforeTheSinksClose() throws Exception {
    sink.rejectOnConfirmation = List.of(1);

    source(true, dlq(), "a", "b", "c").execute("user", sink);

    assertEquals(
        List.of("dlq flush", "finish writes", "dlq b too large", "dlq flush"),
        beforeTerminate().subList(0, 4));
  }

  @Test
  void aStoppedSourceDeadLettersItsLastRejectionsToo() throws Exception {
    sink.rejectOnConfirmation = List.of(0);
    SimpleSourceCommand<String> source = source(false, dlq(), "a");
    Thread loop = Thread.ofPlatform().start(() -> source.execute("user", sink));
    await(() -> sink.accepted.size() == 1);

    source.requestStop();
    loop.join();

    assertTrue(beforeTerminate().contains("dlq a too large"), calls::toString);
  }

  @Test
  void aDestinationThatNeverAnswersDoesNotHoldUpTheEnd() throws Exception {
    sink.lastWrites = new CompletableFuture<>();
    sink.onFinishWrites = () -> sink.reject(0);

    source(true, dlq(), "a").execute("user", sink);

    assertTrue(beforeTerminate().contains("dlq a too large"), calls::toString);
  }

  @Test
  void aSourceThatHasCommittedStillFinishesTheWritesOfHeldRecords() throws Exception {
    sink.holdsRecords = true;
    sink.rejectOnConfirmation = List.of(0);

    source(true, true, dlq(), "a", "b").execute("user", sink);

    assertEquals(
        List.of("confirm", "commit", "finish writes", "dlq a too large"),
        beforeTerminate().stream().filter(call -> !call.equals("dlq flush")).toList());
  }

  /** Its input was committed before the record was released, so the next run does not read it. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aFailedCommitDoesNotLoseTheKnownRejectionOfAReleasedRecord(boolean commitsPositions)
      throws Exception {
    sink.holdsRecords = true;
    sink.accepts = records -> sink.reject(0);
    sink.confirmationFailure =
        new DeliveryNotConfirmedException("sink", new IllegalStateException("sink is down"));
    positions = commitsPositions;
    SimpleSourceCommand<String> source = source(true, true, dlq(), "a");

    assertSame(
        sink.confirmationFailure,
        assertThrows(DeliveryNotConfirmedException.class, () -> source.execute("user", sink)));

    assertTrue(beforeTerminate().contains("dlq a too large"), calls::toString);
    assertFalse(calls.contains("commit"), calls::toString);
  }

  /** The sinks close while the commit waits, and report nothing from then on. */
  @Test
  void aKnownRejectionIsStoredBeforeTheLastCommitWaitsForDelivery() throws Exception {
    sink.holdsRecords = true;
    sink.accepts = records -> sink.reject(0);
    positions = true;

    source(true, true, dlq(), "a").execute("user", sink);

    assertTrue(calls.indexOf("dlq a too large") < calls.indexOf("confirm"), calls::toString);
    assertTrue(calls.contains("commit"), calls::toString);
  }

  @Test
  void aSourceThatCommitsDoesNotWaitAgainWhenNoRecordsAreHeld() throws Exception {
    source(true, true, dlq(), "a").execute("user", sink);

    assertEquals(
        List.of("confirm", "commit"),
        beforeTerminate().stream().filter(call -> !call.equals("dlq flush")).toList());
  }

  @Test
  void whatIsKnownIsStoredBeforeTheWaitAndAStopEndsTheWait() throws Exception {
    lastWritesTimeout = Duration.ofMinutes(5);
    sink.lastWrites = new CompletableFuture<>();
    sink.accepts = records -> sink.reject(0);
    SimpleSourceCommand<String> source = source(false, dlq(), "a");
    Thread loop = Thread.ofPlatform().start(() -> source.execute("user", sink));
    await(() -> sink.accepted.size() == 1);

    long stopped = System.nanoTime();
    source.requestStop();
    loop.join();

    Duration took = Duration.ofNanos(System.nanoTime() - stopped);
    assertTrue(took.compareTo(Duration.ofSeconds(7)) < 0, took::toString);
    assertTrue(calls.indexOf("dlq a too large") < calls.indexOf("finish writes"), calls::toString);
  }

  @Test
  void aWriteThatFailedDoesNotKeepTheRejectionsOfTheOtherSinksFromTheDlq() throws Exception {
    sink.lastWrites = CompletableFuture.failedFuture(new IllegalStateException("not delivered"));
    sink.rejectOnConfirmation = List.of(0);

    source(true, dlq(), "a").execute("user", sink);

    assertTrue(beforeTerminate().contains("dlq a too large"), calls::toString);
  }

  @Test
  void aFailedFetchStillDeadLettersTheLastRejectionsAndKeepsItsError() throws Exception {
    sink.rejectOnConfirmation = List.of(0);
    fetchFailure = new IllegalStateException("search expired");
    DlqWriter dlq = dlq();
    SimpleSourceCommand<String> source = source(false, dlq, "a");

    assertSame(
        fetchFailure,
        assertThrows(IllegalStateException.class, () -> source.execute("user", sink)));

    assertTrue(beforeTerminate().contains("dlq a too large"), calls::toString);
    verify(dlq).limitRetries(DlqWriter.BATCH_RUN_RETRY_LIMIT);
  }

  @Test
  void anotherFailureOfTheLoopDeadLettersTheLastRejectionsToo() throws Exception {
    sink.rejectOnConfirmation = List.of(0);
    laterRecords = List.of(UNCONVERTIBLE);
    SimpleSourceCommand<String> source = source(false, dlq(), "a");

    assertThrows(UnsupportedOperationException.class, () -> source.execute("user", sink));

    assertTrue(beforeTerminate().contains("dlq a too large"), calls::toString);
  }

  /** Both uploads and the wait have to fit before the shutdown hook closes the sinks. */
  @Test
  void aSlowDeadLetterUploadLeavesLessTimeForTheWaitOfAStop() throws Exception {
    lastWritesTimeout = Duration.ofMinutes(5);
    sink.lastWrites = new CompletableFuture<>();
    DlqWriter dlq = dlq();
    SimpleSourceCommand<String> source = source(false, dlq, "a");
    AtomicBoolean uploaded = new AtomicBoolean();
    doAnswer(
            call -> {
              if (uploaded.compareAndSet(false, true)) {
                Thread.sleep(3000);
              }
              return null;
            })
        .when(dlq)
        .flush();
    Thread loop = Thread.ofPlatform().start(() -> source.execute("user", sink));
    await(() -> sink.accepted.size() == 1);

    long stopped = System.nanoTime();
    source.requestStop();
    loop.join();

    Duration took = Duration.ofNanos(System.nanoTime() - stopped);
    assertTrue(uploaded.get());
    assertTrue(took.compareTo(Duration.ofMillis(4900)) < 0, took::toString);
  }

  @Test
  void aDlqThatFailsAfterAFailedFetchDoesNotHideTheFetchError() throws Exception {
    fetchFailure = new IllegalStateException("search expired");
    DlqWriter dlq = mock(DlqWriter.class);
    doThrow(new IllegalStateException("dlq is down")).when(dlq).flush();
    SimpleSourceCommand<String> source = source(false, dlq, "a");

    assertSame(
        fetchFailure,
        assertThrows(IllegalStateException.class, () -> source.execute("user", sink)));
  }

  @Test
  void withoutADlqTheLastWritesEndBeforeTheSinksCloseToo() throws Exception {
    source(true, null, "a").execute("user", sink);

    assertEquals(List.of("finish writes", "terminate", "check"), calls);
  }

  @Test
  void aRunWithoutCommitsFailsWhenItsLastRecordsWereNotDelivered() throws Exception {
    sink.undelivered = new RecordsNotDeliveredException(Map.of("sink", 1L));
    SimpleSourceCommand<String> source = source(true, dlq(), "a");

    assertSame(
        sink.undelivered,
        assertThrows(RecordsNotDeliveredException.class, () -> source.execute("user", sink)));
  }

  @Test
  void aRejectionThatArrivesWhileTheSinksCloseIsDeadLettered() throws Exception {
    sink.lastRejections = List.of(0);

    source(true, dlq(), "a").execute("user", sink);

    assertEquals(
        List.of("terminate", "dlq a too large", "dlq flush", "check"),
        calls.subList(calls.indexOf("terminate"), calls.size()));
  }

  @Test
  void theRunFailsWhenItsLastRejectionCannotBeStored() throws Exception {
    sink.lastRejections = List.of(0);
    DlqWriter dlq = mock(DlqWriter.class);
    RuntimeException down = new IllegalStateException("dlq is down");
    doThrow(down).when(dlq).writeToDlq(anyLong(), any(), anyString(), anyString());
    SimpleSourceCommand<String> source = source(true, dlq, "a");

    assertSame(down, assertThrows(IllegalStateException.class, () -> source.execute("user", sink)));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aSourceThatReadsItsRecordsAgainLeavesTheLastRejections(boolean commits) throws Exception {
    sink.lastRejections = List.of(0);
    SimpleSourceCommand<String> source = source(false, commits, dlq(), "a");
    CompletableFuture<Void> run = CompletableFuture.runAsync(() -> source.execute("user", sink));
    await(() -> sink.accepted.size() == 1);

    source.requestStop();
    run.get(20, TimeUnit.SECONDS);

    assertFalse(calls.contains("dlq a too large"), calls::toString);
  }

  @Test
  void aSourceThatCommitsLeavesTheLastRejectionsWhenItsInputEnds() throws Exception {
    sink.lastRejections = List.of(0);

    source(true, true, dlq(), "a").execute("user", sink);

    assertFalse(calls.contains("dlq a too large"), calls::toString);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aStoppedSourceEndsNormallyWhateverItsSinksDidNotDeliver(boolean useDlq) throws Exception {
    sink.undelivered = new RecordsNotDeliveredException(Map.of("sink", 1L));
    SimpleSourceCommand<String> source = source(false, useDlq ? dlq() : null, "a");
    CompletableFuture<Void> run = CompletableFuture.runAsync(() -> source.execute("user", sink));
    await(() -> sink.accepted.size() == 1);

    source.requestStop();
    run.get(20, TimeUnit.SECONDS);

    assertFalse(calls.contains("check"), calls::toString);
    assertEquals(useDlq, calls.contains("finish writes"), calls::toString);
  }

  @Test
  void aStopDuringTheLastWritesEndsTheRunNormally() throws Exception {
    lastWritesTimeout = Duration.ofMinutes(5);
    sink.lastWrites = new CompletableFuture<>();
    sink.undelivered = new RecordsNotDeliveredException(Map.of("sink", 1L));
    SimpleSourceCommand<String> source = source(true, null, "a");
    CompletableFuture<Void> run = CompletableFuture.runAsync(() -> source.execute("user", sink));
    await(() -> calls.contains("finish writes"));

    source.requestStop();
    run.get(20, TimeUnit.SECONDS);

    assertFalse(calls.contains("check"), calls::toString);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aSourceThatCommitsIsNotAskedWhetherItsLastRecordsWereDelivered(boolean useDlq)
      throws Exception {
    source(true, true, useDlq ? dlq() : null, "a").execute("user", sink);

    assertFalse(calls.contains("check"), calls::toString);
    assertFalse(calls.contains("finish writes"), calls::toString);
  }

  private List<String> beforeTerminate() {
    return calls.subList(0, calls.indexOf("terminate"));
  }

  private DlqWriter dlq() throws Exception {
    DlqWriter dlq = mock(DlqWriter.class);
    doAnswer(
            call -> {
              SerializedEvent event = call.getArgument(1);
              String value = new String(event.value(), StandardCharsets.UTF_8);
              return calls.add("dlq " + value + " " + call.getArgument(2));
            })
        .when(dlq)
        .writeToDlq(anyLong(), any(), anyString(), anyString());
    doAnswer(call -> calls.add("dlq flush")).when(dlq).flush();
    return dlq;
  }

  /** Fetches the records together, then finds no more. */
  private SimpleSourceCommand<String> source(boolean finite, DlqWriter dlqWriter, String... records)
      throws Exception {
    return source(finite, false, dlqWriter, records);
  }

  private SimpleSourceCommand<String> source(
      boolean finite, boolean commits, DlqWriter dlqWriter, String... records) throws Exception {
    Fetcher<String> fetcher =
        new Fetcher<>() {
          private boolean fetched;

          @Override
          public List<String> fetch() {
            if (fetched && fetchFailure != null) {
              throw fetchFailure;
            }
            List<String> batch = fetched ? laterRecords : List.of(records);
            fetched = true;
            return batch;
          }

          @Override
          public boolean isExhausted() {
            return finite && fetched;
          }

          @Override
          public CommitStrategy commitStrategy() {
            return commits ? BatchCommitStrategy.ofBatchSize(100) : NoCommitStrategy.INSTANCE;
          }

          @Override
          public Committer committer() {
            if (positions) {
              return new PositionCommitter() {
                @Override
                public Position positionThrough(int handledRecords) {
                  return () -> calls.add("commit");
                }

                @Override
                public void commit() {
                  throw new AssertionError("expected a position");
                }
              };
            }
            return commits ? () -> calls.add("commit") : null;
          }

          @Override
          public void close() {}
        };
    RawDataConverter<String> converter =
        (sourceRecord, context) -> {
          if (sourceRecord.equals(UNCONVERTIBLE)) {
            throw new UnsupportedOperationException();
          }
          return ConvertedResult.success(
              List.of((RecordFleakData) FleakData.wrap(Map.of("id", sourceRecord))), sourceRecord);
        };
    return SourceLoopHarness.source(
        fetcher,
        converter,
        text -> new SerializedEvent(null, text.getBytes(StandardCharsets.UTF_8), null),
        dlqWriter,
        finite ? SourceType.BATCH : SourceType.STREAMING,
        lastWritesTimeout);
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out");
      Thread.sleep(5);
    }
  }

  private final class LateSink implements SourceEventAcceptor {
    final List<List<RecordFleakData>> accepted = new CopyOnWriteArrayList<>();
    private final List<RejectedInput> rejected = new ArrayList<>();
    volatile List<Integer> rejectOnConfirmation = List.of();
    volatile List<Integer> lastRejections = List.of();
    volatile boolean holdsRecords;
    volatile DeliveryNotConfirmedException confirmationFailure;
    volatile RecordsNotDeliveredException undelivered;
    volatile CompletableFuture<Void> lastWrites = CompletableFuture.completedFuture(null);
    volatile Runnable onFinishWrites = () -> {};
    volatile Consumer<List<RecordFleakData>> accepts = records -> {};

    synchronized void reject(int index) {
      List<RecordFleakData> input = accepted.get(index);
      rejected.add(new RejectedInput(input, input.getFirst(), "sink", "too large"));
    }

    @Override
    public void accept(List<RecordFleakData> records) {
      accepted.add(records);
      accepts.accept(records);
    }

    @Override
    public Future<?> finishWrites() {
      calls.add("finish writes");
      onFinishWrites.run();
      rejectOnConfirmation.forEach(this::reject);
      rejectOnConfirmation = List.of();
      return lastWrites;
    }

    @Override
    public DeliveryCheck markDelivery() {
      return new DeliveryCheck() {
        @Override
        public boolean isDelivered() {
          return false;
        }

        @Override
        public void awaitDelivered() {
          beforeCommit();
        }
      };
    }

    @Override
    public void beforeCommit() {
      calls.add("confirm");
      if (confirmationFailure != null) {
        throw confirmationFailure;
      }
    }

    @Override
    public boolean holdsRecords() {
      return holdsRecords;
    }

    @Override
    public synchronized List<RejectedInput> takeRejectedInputs() {
      List<RejectedInput> taken = List.copyOf(rejected);
      rejected.clear();
      return taken;
    }

    @Override
    public List<RejectedInput> takeLastRejectedInputs() {
      lastRejections.forEach(this::reject);
      return takeRejectedInputs();
    }

    @Override
    public void terminate() {
      calls.add("terminate");
    }

    @Override
    public void checkLastWrites() {
      calls.add("check");
      if (undelivered != null) {
        throw undelivered;
      }
    }
  }
}
