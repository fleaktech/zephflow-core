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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A buffered flusher reports records as delivered only once the flush carrying them has finished,
 * so a source never commits records the flusher still holds in memory.
 */
class AbstractBufferedFlusherDeliveryTest {

  private final TestFlusher flusher = new TestFlusher(3);

  @AfterEach
  void close() {
    flusher.sendGate.countDown();
    flusher.close();
  }

  @Test
  void bufferedRecordsAreNotDelivered() throws Exception {
    flusher.flush(events(2), Map.of());

    DeliveryCheck delivery = flusher.markDelivery();

    assertFalse(delivery.isDelivered());
    assertEquals(2, flusher.undeliveredRecords());
  }

  @Test
  void recordsAreDeliveredOnceTheTimerHasSentThem() throws Exception {
    flusher.flush(events(2), Map.of());
    DeliveryCheck delivery = flusher.markDelivery();

    flusher.executeScheduledFlush();

    assertTrue(delivery.isDelivered());
    assertEquals(0, flusher.undeliveredRecords());
  }

  @Test
  void aFullBatchIsDeliveredByTheWriteThatFillsIt() throws Exception {
    flusher.flush(events(3), Map.of());

    assertTrue(flusher.markDelivery().isDelivered());
  }

  @Test
  void aBatchTheTimerIsStillSendingIsNotDelivered() throws Exception {
    flusher.flush(events(2), Map.of());
    flusher.sendGate = new CountDownLatch(1);
    CompletableFuture<Void> timerFlush = CompletableFuture.runAsync(flusher::executeScheduledFlush);
    assertTrue(flusher.sendStarted.await(10, TimeUnit.SECONDS));

    DeliveryCheck delivery = flusher.markDelivery();

    assertFalse(delivery.isDelivered(), "the buffer is empty but the batch is not sent yet");
    flusher.sendGate.countDown();
    timerFlush.get(10, TimeUnit.SECONDS);
    assertTrue(delivery.isDelivered());
  }

  @Test
  void awaitingDeliverySendsTheHeldRecords() throws Exception {
    flusher.flush(events(2), Map.of());
    DeliveryCheck delivery = flusher.markDelivery();

    delivery.awaitDelivered();

    assertTrue(delivery.isDelivered());
    assertEquals(List.of(2), flusher.sentBatchSizes);
  }

  @Test
  void recordsWrittenAfterTheMarkDoNotHoldItBack() throws Exception {
    flusher.flush(events(2), Map.of());
    DeliveryCheck delivery = flusher.markDelivery();
    flusher.executeScheduledFlush();

    flusher.flush(events(1), Map.of());

    assertTrue(delivery.isDelivered());
    assertFalse(flusher.markDelivery().isDelivered());
  }

  @Test
  void aBatchWhoseSendFailedNoLongerHoldsBackTheMark() throws Exception {
    flusher.flush(events(2), Map.of());
    DeliveryCheck delivery = flusher.markDelivery();
    flusher.sendFailure = new IllegalStateException("rejected");

    flusher.executeScheduledFlush();

    assertTrue(delivery.isDelivered(), "rejected records are handled, as errors");
    assertEquals(0, flusher.undeliveredRecords());
  }

  record CutShortDelivery(boolean delivered, int undeliveredRecords, String awaitFailure) {}

  @Test
  void aBatchCutShortAtTheTerminationDeadlineIsNeverDelivered() throws Exception {
    flusher.flush(events(2), Map.of());
    DeliveryCheck delivery = flusher.markDelivery();
    flusher.sendGate = new CountDownLatch(1);
    flusher.prepareForTermination(Instant.now().plusMillis(500));

    flusher.executeScheduledFlush();

    String awaitFailure = "none";
    try {
      delivery.awaitDelivered();
    } catch (Exception e) {
      awaitFailure = e.getClass().getSimpleName();
    }
    assertEquals(
        new CutShortDelivery(false, 2, "DeliveryNotConfirmedException"),
        new CutShortDelivery(delivery.isDelivered(), flusher.undeliveredRecords(), awaitFailure));
  }

  @Test
  void aBatchThatFailsWhileTheFlusherClosesIsNeverDelivered() throws Exception {
    flusher.flush(events(2), Map.of());
    DeliveryCheck delivery = flusher.markDelivery();
    flusher.sendFailure = new IllegalStateException("destination down");

    flusher.close();

    String awaitFailure = "none";
    try {
      delivery.awaitDelivered();
    } catch (Exception e) {
      awaitFailure = e.getClass().getSimpleName();
    }
    assertEquals(
        new CutShortDelivery(false, 2, "DeliveryNotConfirmedException"),
        new CutShortDelivery(delivery.isDelivered(), flusher.undeliveredRecords(), awaitFailure));
  }

  record StoreOutcome(boolean delivered, int undeliveredRecords) {}

  @Test
  void recordsTheStoreCouldNotKeepAtTerminationAreNeverDelivered() throws Exception {
    flusher.enableStoreForward(new FullStore(), failure -> true);
    flusher.flush(events(2), Map.of());
    DeliveryCheck delivery = flusher.markDelivery();
    flusher.prepareForTermination(Instant.now().plusSeconds(5));

    flusher.moveBufferedToStore();

    assertEquals(
        new StoreOutcome(false, 2),
        new StoreOutcome(delivery.isDelivered(), flusher.undeliveredRecords()));
  }

  private static SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events(int count) {
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    for (int i = 0; i < count; i++) {
      RecordFleakData record = (RecordFleakData) FleakData.wrap(Map.of("id", i));
      events.add(record, record);
    }
    return events;
  }

  private static final class FullStore implements SinkStoreForward {
    @Override
    public boolean isBuffering() {
      return true;
    }

    @Override
    public boolean shouldBuffer(Throwable failure) {
      return true;
    }

    @Override
    public int offer(List<RecordFleakData> records) {
      return 0;
    }

    @Override
    public void start(ReplayTarget target) {}

    @Override
    public void close() {}
  }

  private static final class TestFlusher extends AbstractBufferedFlusher<RecordFleakData> {
    private final int batchSize;
    private final List<Integer> sentBatchSizes = new CopyOnWriteArrayList<>();
    private final CountDownLatch sendStarted = new CountDownLatch(1);
    private volatile CountDownLatch sendGate = new CountDownLatch(0);
    private volatile Exception sendFailure;

    TestFlusher(int batchSize) {
      super(
          null,
          null,
          "test-node",
          mock(FleakCounter.class),
          mock(FleakCounter.class),
          mock(FleakCounter.class));
      this.batchSize = batchSize;
    }

    @Override
    protected int getBatchSize() {
      return batchSize;
    }

    @Override
    protected SimpleSinkCommand.FlushResult doFlushWithRetry(
        List<Pair<RecordFleakData, RecordFleakData>> batch) throws Exception {
      return doFlush(batch);
    }

    @Override
    protected SimpleSinkCommand.FlushResult doFlush(
        List<Pair<RecordFleakData, RecordFleakData>> batch) throws Exception {
      if (sendFailure != null) {
        throw sendFailure;
      }
      sendStarted.countDown();
      assertTrue(sendGate.await(10, TimeUnit.SECONDS));
      sentBatchSizes.add(batch.size());
      return new SimpleSinkCommand.FlushResult(batch.size(), 0, List.of());
    }

    @Override
    protected void ensureCanWriteRecord(RecordFleakData record) {}

    @Override
    public void close() {
      stopFlushTimer();
    }
  }
}
