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
package io.fleak.zephflow.lib.commands.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import io.fleak.zephflow.api.CommitBarrierSink.RejectedWrite;
import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Records a buffered flush fails after their write returned are reported with their input. */
class AbstractBufferedFlusherRejectedWriteTest {

  private static final String REFUSED = "refused";

  private final AtomicLong sinkErrors = new AtomicLong();
  private final TestFlusher flusher = new TestFlusher(3);

  @AfterEach
  void close() {
    flusher.close();
  }

  @Test
  void aTimedWriteReportsOnlyTheRecordsThatFailedWithTheirInputs() throws Exception {
    RecordFleakData bad = record("bad");
    List<RecordFleakData> goodInput = List.of(record("good"));
    List<RecordFleakData> badInput = List.of(bad);
    write(goodInput);
    write(badInput);

    flusher.executeScheduledFlush();

    List<RejectedWrite> rejected = flusher.takeRejectedWrites();
    assertEquals(1, rejected.size());
    assertSame(badInput, rejected.getFirst().input());
    assertSame(bad, rejected.getFirst().written());
    assertEquals(REFUSED, rejected.getFirst().errorMessage());
    assertEquals(List.of(), flusher.takeRejectedWrites(), "each is returned once");
    assertEquals(1, sinkErrors.get());
  }

  @Test
  void aWriteTheSourceWaitsForReportsItsFailedRecords() throws Exception {
    List<RecordFleakData> input = List.of(record("bad"));
    write(input);

    flusher.markDelivery().awaitDelivered();

    assertSame(input, flusher.takeRejectedWrites().getFirst().input());
  }

  @Test
  void aSourceThatSeesARecordDeliveredAlsoSeesItsRejection() throws Exception {
    for (int i = 0; i < 2_000; i++) {
      write(List.of(record("bad")));
      DeliveryCheck delivery = flusher.markDelivery();
      CompletableFuture<Integer> source =
          CompletableFuture.supplyAsync(
              () -> {
                while (!delivery.isDelivered()) {
                  Thread.onSpinWait();
                }
                return flusher.takeRejectedWrites().size();
              });

      flusher.executeScheduledFlush();

      assertEquals(1, source.get(10, TimeUnit.SECONDS));
    }
  }

  @Test
  void aTimedWriteThatThrowsReportsItsWholeBatch() throws Exception {
    write(List.of(record("a")));
    write(List.of(record("b")));
    flusher.throwFromRecovery = true;

    flusher.executeScheduledFlush();

    assertEquals(2, flusher.takeRejectedWrites().size());
    assertEquals(2, sinkErrors.get());
  }

  @Test
  void aFullBufferReportsOnlyFailuresOfEarlierInputs() throws Exception {
    List<RecordFleakData> earlier = List.of(record("bad"));
    write(earlier);

    SimpleSinkCommand.FlushResult result =
        write(List.of(record("bad"), record("good"), record("good")));

    assertEquals(2, result.errorOutputList().size(), "the write still returns every failure");
    List<RejectedWrite> rejected = flusher.takeRejectedWrites();
    assertEquals(1, rejected.size());
    assertSame(earlier, rejected.getFirst().input());
  }

  @Test
  void recordsGivenUpOnAtTerminationAreNotReportedBecauseTheyAreReadAgain() throws Exception {
    write(List.of(record("bad")));
    flusher.prepareForTermination(Instant.now().plusSeconds(5));

    flusher.executeScheduledFlush();

    assertEquals(List.of(), flusher.takeRejectedWrites());
    assertEquals(1, flusher.undeliveredRecords());
  }

  /** For a source that does not read them again. */
  @Test
  void aRecordRejectedAtTerminationCountsUntilItIsTakenAsTheLast() throws Exception {
    List<RecordFleakData> input = List.of(record("bad"), record("good"), record("unsent"));
    flusher.attributeWritesTo(input);
    flusher.flush(events(input.subList(0, 2)), Map.of());
    flusher.prepareForTermination(Instant.now().plusSeconds(5));

    flusher.executeScheduledFlush();

    assertEquals(1, flusher.undeliveredWrites());
    List<RejectedWrite> last = flusher.takeLastRejectedWrites();
    assertEquals(0, flusher.undeliveredWrites());
    assertEquals(1, last.size());
    assertSame(input, last.getFirst().input());
    assertEquals(List.of(), flusher.takeLastRejectedWrites(), "each is returned once");
  }

  @Test
  void anUnattributedRecordRejectedAtTerminationDoesNotCount() throws Exception {
    flusher.flush(events(List.of(record("bad"), record("good"))), Map.of());
    flusher.prepareForTermination(Instant.now().plusSeconds(5));

    flusher.executeScheduledFlush();

    assertEquals(0, flusher.undeliveredWrites());
  }

  /** Nobody hears about them without a dead-letter queue. */
  @Test
  void unattributedRecordsLostToTheDestinationStayCounted() throws Exception {
    flusher.flush(events(List.of(record("bad"), record("unsent"))), Map.of());

    flusher.executeScheduledFlush();

    assertEquals(1, flusher.undeliveredWrites());
  }

  @Test
  void attributedRecordsLostToTheDestinationAreReportedInstead() throws Exception {
    write(List.of(record("unsent")));

    flusher.executeScheduledFlush();

    assertEquals(1, flusher.takeRejectedWrites().size());
    assertEquals(0, flusher.undeliveredWrites());
  }

  @Test
  void onlyTheRecordsOfAGivenUpBatchThatWereNotSentCountAsUndelivered() throws Exception {
    write(List.of(record("unsent"), record("good")));
    flusher.prepareForTermination(Instant.now().plusSeconds(5));

    flusher.executeScheduledFlush();

    assertEquals(1, flusher.undeliveredWrites());
  }

  @Test
  void aRejectionCountsAsUndeliveredUntilTheSourceTakesIt() throws Exception {
    write(List.of(record("bad"), record("good")));
    assertEquals(2, flusher.undeliveredWrites());
    flusher.executeScheduledFlush();
    assertEquals(1, flusher.undeliveredWrites());

    flusher.takeRejectedWrites();

    assertEquals(0, flusher.undeliveredWrites());
  }

  @Test
  void writesWithoutAnInputAreNotKept() throws Exception {
    flusher.flush(events(List.of(record("bad"))), Map.of());

    flusher.executeScheduledFlush();

    assertEquals(List.of(), flusher.takeRejectedWrites());
    assertEquals(1, sinkErrors.get());
  }

  private SimpleSinkCommand.FlushResult write(List<RecordFleakData> input) throws Exception {
    flusher.attributeWritesTo(input);
    return flusher.flush(events(input), Map.of());
  }

  private static SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events(
      List<RecordFleakData> records) {
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    records.forEach(record -> events.add(record, record));
    return events;
  }

  private static RecordFleakData record(String kind) {
    return (RecordFleakData) FleakData.wrap(Map.of("kind", kind));
  }

  private final class TestFlusher extends AbstractBufferedFlusher<RecordFleakData> {
    private final int batchSize;
    private boolean throwFromRecovery;

    TestFlusher(int batchSize) {
      super(null, null, "test-node", counter(null), counter(null), counter(sinkErrors));
      this.batchSize = batchSize;
    }

    @Override
    protected int getBatchSize() {
      return batchSize;
    }

    @Override
    protected SimpleSinkCommand.FlushResult doFlushWithRecovery(
        List<Pair<RecordFleakData, RecordFleakData>> batch) {
      if (throwFromRecovery) {
        throw new IllegalStateException("broken");
      }
      return doFlush(batch);
    }

    @Override
    protected SimpleSinkCommand.FlushResult doFlush(
        List<Pair<RecordFleakData, RecordFleakData>> batch) {
      List<ErrorOutput> errors =
          batch.stream()
              .map(Pair::getLeft)
              .filter(record -> !"good".equals(record.unwrap().get("kind")))
              .map(
                  record ->
                      new ErrorOutput(
                          record, REFUSED, "unsent".equals(record.unwrap().get("kind"))))
              .toList();
      return new SimpleSinkCommand.FlushResult(batch.size() - errors.size(), 0, errors);
    }

    @Override
    protected void ensureCanWriteRecord(RecordFleakData record) {}

    @Override
    public void close() {
      stopFlushTimer();
    }
  }

  private static FleakCounter counter(AtomicLong total) {
    return new FleakCounter() {
      @Override
      public void increase(Map<String, String> additionalTags) {
        increase(1, additionalTags);
      }

      @Override
      public void increase(long n, Map<String, String> additionalTags) {
        if (total != null) {
          total.addAndGet(n);
        }
      }
    };
  }
}
