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

import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.DeliveryNotConfirmedException;
import io.fleak.zephflow.api.PipelineTerminatedException;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.structure.RecordFleakData;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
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

  private SimpleSourceCommand<Integer> start() {
    SimpleSourceCommand<Integer> source = SourceLoopHarness.source(fetcher, converter(), null);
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
