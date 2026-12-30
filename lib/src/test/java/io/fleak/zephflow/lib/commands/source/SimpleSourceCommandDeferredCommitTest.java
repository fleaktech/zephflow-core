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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.DeliveryNotConfirmedException;
import io.fleak.zephflow.api.PipelineTerminatedException;
import io.fleak.zephflow.api.SourceCommand;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.dlq.DeadLetterNotStoredException;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A source with a {@link Fetcher.PositionCommitter} commits a read position only once the sinks
 * have delivered every record before it, so records a sink still holds in memory are never
 * committed away.
 */
class SimpleSourceCommandDeferredCommitTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  private final List<String> calls = new CopyOnWriteArrayList<>();
  private final List<Integer> committedPositions = new CopyOnWriteArrayList<>();
  private final AtomicInteger accepted = new AtomicInteger();
  private final AtomicInteger marks = new AtomicInteger();
  private final AtomicBoolean delivered = new AtomicBoolean();
  private volatile int terminatedAtRecord;
  private volatile boolean givesUpWrites;
  private volatile List<List<Integer>> fetches = List.of();
  private volatile boolean deadLetterStoreDown;
  private volatile int failedAtRecord;
  private volatile Runnable beforeFailure = () -> {};
  private volatile int rejectedWhenHeldRecordsAreSent;
  private final List<List<RecordFleakData>> inputs = new CopyOnWriteArrayList<>();
  private final Queue<SourceEventAcceptor.RejectedInput> rejections = new ConcurrentLinkedQueue<>();
  private final DlqWriter dlqWriter = mock();
  private Thread loop;
  private volatile Throwable loopFailure;

  private final Fetcher<Integer> fetcher =
      new Fetcher<>() {
        private int fetchIndex;
        private List<Integer> latest = List.of();

        @Override
        public List<Integer> fetch() {
          latest = fetchIndex < fetches.size() ? fetches.get(fetchIndex++) : List.of();
          return latest;
        }

        @Override
        public CommitStrategy commitStrategy() {
          return BatchCommitStrategy.ofBatchSize(2);
        }

        @Override
        public Committer committer() {
          return new PositionCommitter() {
            @Override
            public void commit() {
              throw new AssertionError("expected a position commit");
            }

            @Override
            public Position positionThrough(int handledRecords) {
              int lastRecord = latest.get(handledRecords - 1);
              return () -> {
                calls.add("commit " + lastRecord);
                committedPositions.add(lastRecord);
              };
            }
          };
        }

        @Override
        public void pause() {
          calls.add("pause");
        }

        @Override
        public void close() {}
      };

  private final SourceEventAcceptor acceptor =
      new SourceEventAcceptor() {
        @Override
        public void accept(List<RecordFleakData> records) {
          if (accepted.incrementAndGet() == terminatedAtRecord) {
            throw new PipelineTerminatedException("Pipeline terminated while processing records");
          }
          inputs.add(records);
          if (inputs.size() == failedAtRecord) {
            beforeFailure.run();
            throw new IllegalStateException("record failed");
          }
        }

        @Override
        public List<RejectedInput> takeRejectedInputs() {
          List<RejectedInput> taken = new ArrayList<>();
          RejectedInput rejected;
          while ((rejected = rejections.poll()) != null) {
            taken.add(rejected);
          }
          return taken;
        }

        @Override
        public void beforeCommit() {
          throw new AssertionError("a position committer marks delivery instead");
        }

        @Override
        public DeliveryCheck markDelivery() {
          marks.incrementAndGet();
          return new DeliveryCheck() {
            @Override
            public boolean isDelivered() {
              return delivered.get();
            }

            @Override
            public void awaitDelivered() {
              calls.add("send held records");
              if (givesUpWrites) {
                throw new DeliveryNotConfirmedException("sink", new IllegalStateException("down"));
              }
              if (rejectedWhenHeldRecordsAreSent > 0) {
                reject(rejectedWhenHeldRecordsAreSent);
              }
              delivered.set(true);
            }
          };
        }

        @Override
        public void terminate() {
          calls.add("close sinks");
        }
      };

  @AfterEach
  void stopLoop() throws InterruptedException {
    if (loop != null) {
      loop.interrupt();
      loop.join(TIMEOUT.toMillis());
    }
  }

  @Test
  void aPositionIsNotCommittedWhileTheSinksStillHoldItsRecords() throws Exception {
    fetches = List.of(List.of(1, 2, 3));
    SimpleSourceCommand<Integer> source = start();

    awaitTrue(() -> marks.get() == 2);
    Thread.sleep(300);

    assertEquals(3, accepted.get());
    assertEquals(List.of(), committedPositions, "nothing is delivered yet");
    source.requestStop();
  }

  @Test
  void everyDeliveredPositionIsCommittedInOrderOnceInputIsIdle() throws Exception {
    fetches = List.of(List.of(1, 2, 3));
    SimpleSourceCommand<Integer> source = start();
    awaitTrue(() -> marks.get() == 2);

    delivered.set(true);

    awaitTrue(() -> committedPositions.size() == 2);
    assertEquals(
        List.of(2, 3), committedPositions, "a position may cover only the records after the last");
    source.requestStop();
  }

  @Test
  void pausingSendsHeldRecordsAndCommitsEveryPositionBeforeGivingUpTheInput() throws Exception {
    fetches = List.of(List.of(1, 2, 3));
    SimpleSourceCommand<Integer> source = start();
    awaitTrue(() -> marks.get() == 2);

    source.requestPause();
    awaitTrue(source::isPaused);

    assertEquals(
        List.of("send held records", "commit 2", "commit 3", "pause"), new ArrayList<>(calls));
    source.requestStop();
  }

  @Test
  void stoppingSendsHeldRecordsAndCommitsEveryPosition() throws Exception {
    fetches = List.of(List.of(1, 2, 3));
    SimpleSourceCommand<Integer> source = start();
    awaitTrue(() -> marks.get() == 2);

    source.requestStop();
    loop.join(TIMEOUT.toMillis());

    assertFalse(loop.isAlive());
    assertEquals(
        List.of("send held records", "commit 2", "commit 3", "close sinks"),
        new ArrayList<>(calls));
  }

  @Test
  void aRecordThatFailsWhileStoppingIsReadAgainButNotTheOnesBeforeIt() throws Exception {
    fetches = List.of(List.of(1, 2, 3, 4, 5));
    terminatedAtRecord = 4;

    start();
    loop.join(TIMEOUT.toMillis());

    assertFalse(loop.isAlive());
    assertEquals(
        List.of("send held records", "commit 2", "commit 3", "close sinks"),
        new ArrayList<>(calls));
  }

  @Test
  void aStopWithoutConfirmedDeliveryCommitsNothingAndDoesNotFailTheRun() throws Exception {
    fetches = List.of(List.of(1, 2, 3));
    givesUpWrites = true;
    SimpleSourceCommand<Integer> source = start();
    awaitTrue(() -> marks.get() == 2);

    source.requestStop();
    loop.join(TIMEOUT.toMillis());

    assertFalse(loop.isAlive());
    assertNull(loopFailure);
    assertEquals(List.of("send held records", "close sinks"), new ArrayList<>(calls));
  }

  @Test
  void aFailedDeliveryMarkStopsTheSourceWithoutCommitting() throws Exception {
    fetches = List.of(List.of(1, 2, 3));
    SourceEventAcceptor failingAcceptor =
        new SourceEventAcceptor() {
          @Override
          public void accept(List<RecordFleakData> records) {}

          @Override
          public DeliveryCheck markDelivery() {
            throw new IllegalStateException("records not acknowledged");
          }

          @Override
          public void terminate() {}
        };
    SimpleSourceCommand<Integer> source = SourceLoopHarness.source(fetcher, converter(), null);
    loop = new Thread(() -> source.execute("user", failingAcceptor));
    loop.start();

    loop.join(TIMEOUT.toMillis());

    assertFalse(loop.isAlive());
    assertEquals(List.of(), committedPositions);
  }

  @Test
  void aRecordRejectedAfterItsPositionWasTakenIsDeadLetteredOnceBeforeTheCommit() throws Exception {
    fetches = List.of(List.of(1, 2, 3));
    SimpleSourceCommand<Integer> source = startWithDlq();
    awaitTrue(() -> marks.get() == 2);

    reject(2);
    reject(2);
    delivered.set(true);

    awaitTrue(() -> committedPositions.size() == 2);
    assertEquals(List.of("dead letter 2", "commit 2", "commit 3"), new ArrayList<>(calls));
    source.requestStop();
  }

  @Test
  void stoppingDeadLettersWhatTheLastWriteRejectedBeforeTheCommit() throws Exception {
    fetches = List.of(List.of(1, 2, 3));
    rejectedWhenHeldRecordsAreSent = 3;
    SimpleSourceCommand<Integer> source = startWithDlq();
    awaitTrue(() -> marks.get() == 2);

    source.requestStop();
    loop.join(TIMEOUT.toMillis());

    assertEquals(
        List.of("send held records", "dead letter 3", "commit 2", "commit 3", "close sinks"),
        new ArrayList<>(calls));
  }

  @Test
  void aRejectionIsStillDeadLetteredWhenEveryRecordOfALaterFetchFailed() throws Exception {
    fetches = List.of(List.of(1, 2), List.of(3));
    failedAtRecord = 3;
    beforeFailure = () -> reject(1);
    SimpleSourceCommand<Integer> source = startWithDlq();

    awaitTrue(() -> calls.contains("dead letter 1"));
    delivered.set(true);

    awaitTrue(() -> committedPositions.size() == 1);
    assertEquals(List.of("dead letter 3", "dead letter 1", "commit 2"), new ArrayList<>(calls));
    source.requestStop();
  }

  @Test
  void aRejectedRecordTheDlqCannotStoreIsNotCommitted() throws Exception {
    fetches = List.of(List.of(1, 2, 3));
    startWithDlq();
    awaitTrue(() -> marks.get() == 2);

    deadLetterStoreDown = true;
    reject(1);
    delivered.set(true);
    loop.join(TIMEOUT.toMillis());

    assertInstanceOf(DeadLetterNotStoredException.class, loopFailure);
    assertEquals(List.of(), committedPositions);
  }

  private void reject(int record) {
    rejections.add(
        new SourceEventAcceptor.RejectedInput(inputs.get(record - 1), null, "sink", "refused"));
  }

  private SimpleSourceCommand<Integer> startWithDlq() {
    RawDataEncoder<Integer> encoder =
        record -> new SerializedEvent(null, record.toString().getBytes(), null);
    doAnswer(
            invocation -> {
              if (deadLetterStoreDown) {
                throw new DeadLetterNotStoredException("store down", null);
              }
              SerializedEvent raw = invocation.getArgument(1);
              calls.add("dead letter " + new String(raw.value()));
              return null;
            })
        .when(dlqWriter)
        .writeToDlq(anyLong(), any(), anyString(), anyString());
    RawDataConverter<Integer> ownInputs =
        (record, context) ->
            ConvertedResult.success(
                List.of((RecordFleakData) FleakData.wrap(Map.of("id", record))), record);
    SimpleSourceCommand<Integer> source =
        SourceLoopHarness.source(
            fetcher, ownInputs, encoder, dlqWriter, SourceCommand.SourceType.STREAMING);
    return start(source);
  }

  private SimpleSourceCommand<Integer> start() {
    return start(SourceLoopHarness.source(fetcher, converter(), null));
  }

  private SimpleSourceCommand<Integer> start(SimpleSourceCommand<Integer> source) {
    loop = new Thread(() -> source.execute("user", acceptor));
    loop.setUncaughtExceptionHandler((thread, thrown) -> loopFailure = thrown);
    loop.start();
    return source;
  }

  private static RawDataConverter<Integer> converter() {
    return SourceLoopHarness.oneEventPerRecord();
  }

  private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TIMEOUT.toNanos();
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out");
      Thread.sleep(10);
    }
  }
}
