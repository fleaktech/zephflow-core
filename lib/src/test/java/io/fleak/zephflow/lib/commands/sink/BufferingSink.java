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

import static org.mockito.Mockito.mock;

import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.RecordFleakData;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.lang3.tuple.Pair;

/**
 * Hands a source's records to a real buffered flusher, as the DAG runner hands them to a sink that
 * batches records in memory, so the source sees the flusher's own delivery tracking. The batch is
 * written when the test runs the scheduled flush, or when the source asks for delivery.
 */
public class BufferingSink implements SourceEventAcceptor {

  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  private final BufferingFlusher flusher = new BufferingFlusher();
  private final AtomicInteger acceptedBatches = new AtomicInteger();

  @Override
  public void accept(List<RecordFleakData> records) {
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    records.forEach(record -> events.add(record, record));
    try {
      flusher.flush(events, Map.of());
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
    acceptedBatches.incrementAndGet();
  }

  @Override
  public void beforeCommit() {
    try {
      flusher.awaitDeliveryConfirmation();
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  public DeliveryCheck markDelivery() {
    return flusher.markDelivery();
  }

  @Override
  public void terminate() {}

  public int acceptedBatches() {
    return acceptedBatches.get();
  }

  /** The sizes of the batches written so far. */
  public List<Integer> writtenBatchSizes() {
    return List.copyOf(flusher.writtenBatchSizes);
  }

  /** Writes the held records, as the flush timer does. */
  public void writeHeldRecords() {
    flusher.executeScheduledFlush();
  }

  /** Makes the next writes wait until {@link #releaseWrites}. */
  public void blockWrites() {
    flusher.writeGate = new CountDownLatch(1);
  }

  public boolean awaitWriteStarted() throws InterruptedException {
    return flusher.writeStarted.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
  }

  public void releaseWrites() {
    flusher.writeGate.countDown();
  }

  /** Gives writes the time a stopping pipeline has left for them; a write cut short is given up. */
  public void giveUpWritesAfter(Duration remaining) {
    flusher.prepareForTermination(Instant.now().plus(remaining));
  }

  public void close() {
    releaseWrites();
    flusher.close();
  }

  private static final class BufferingFlusher extends AbstractBufferedFlusher<RecordFleakData> {
    private final List<Integer> writtenBatchSizes = new CopyOnWriteArrayList<>();
    private final CountDownLatch writeStarted = new CountDownLatch(1);
    private volatile CountDownLatch writeGate = new CountDownLatch(0);

    BufferingFlusher() {
      super(
          null,
          null,
          "buffering-sink",
          mock(FleakCounter.class),
          mock(FleakCounter.class),
          mock(FleakCounter.class));
    }

    @Override
    protected int getBatchSize() {
      return 1000;
    }

    @Override
    protected SimpleSinkCommand.FlushResult doFlush(
        List<Pair<RecordFleakData, RecordFleakData>> batch) throws InterruptedException {
      writeStarted.countDown();
      if (!writeGate.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
        throw new IllegalStateException("write was never released");
      }
      writtenBatchSizes.add(batch.size());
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
