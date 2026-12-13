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
import io.fleak.zephflow.lib.commands.sink.HeldRecordsSink;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * A write the sink gives up on once the pipeline is stopping is not delivered, so a source with a
 * {@link Fetcher.PositionCommitter} never commits the records it carried.
 */
class SimpleSourceCommandAbandonedWriteTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  private final List<Integer> committedPositions = new CopyOnWriteArrayList<>();
  private final AtomicInteger marks = new AtomicInteger();

  record Outcome(List<Integer> committedPositions, String loopFailure) {}

  @Test
  void aPositionWhoseWriteWasGivenUpAtShutdownIsNeverCommitted() throws Exception {
    HeldRecordsSink sink =
        new HeldRecordsSink() {
          @Override
          public DeliveryCheck markDelivery() {
            marks.incrementAndGet();
            return super.markDelivery();
          }
        };
    SimpleSourceCommand<Integer> source =
        SourceLoopHarness.source(
            fetcher(List.of(1, 2)), SourceLoopHarness.oneEventPerRecord(), null);
    AtomicReference<String> loopFailure = new AtomicReference<>("none");
    Thread loop =
        new Thread(
            () -> {
              try {
                source.execute("user", sink);
              } catch (Exception e) {
                loopFailure.set(e.getClass().getSimpleName());
              }
            });
    loop.start();
    try {
      awaitMarks(1);

      sink.giveUpHeldWriteAtShutdown();
      Thread.sleep(300);
      source.requestPause();
      loop.join(TIMEOUT.toMillis());
    } finally {
      source.requestStop();
      loop.join(TIMEOUT.toMillis());
    }

    assertEquals(
        new Outcome(List.of(), "DeliveryNotConfirmedException"),
        new Outcome(List.copyOf(committedPositions), loopFailure.get()));
  }

  private Fetcher<Integer> fetcher(List<Integer> records) {
    return new Fetcher<>() {
      private boolean fetched;

      @Override
      public List<Integer> fetch() {
        if (fetched) {
          return List.of();
        }
        fetched = true;
        return records;
      }

      @Override
      public CommitStrategy commitStrategy() {
        return BatchCommitStrategy.ofBatchSize(records.size());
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
            int lastRecord = records.get(handledRecords - 1);
            return () -> committedPositions.add(lastRecord);
          }
        };
      }

      @Override
      public void close() {}
    };
  }

  private void awaitMarks(int expected) throws InterruptedException {
    long deadline = System.nanoTime() + TIMEOUT.toNanos();
    while (marks.get() < expected) {
      assertTrue(System.nanoTime() < deadline, "timed out");
      Thread.sleep(10);
    }
  }
}
