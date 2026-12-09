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
import org.apache.commons.lang3.tuple.Pair;

/**
 * Hands a source's records to a real buffered flusher that holds them in memory and whose
 * destination is down, so the source sees the flusher's own delivery tracking.
 */
public class HeldRecordsSink implements SourceEventAcceptor {

  private final DownDestinationFlusher flusher = new DownDestinationFlusher();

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
  }

  @Override
  public DeliveryCheck markDelivery() {
    return flusher.markDelivery();
  }

  /**
   * The pipeline is told to stop and the scheduled flush then sends the held records; the
   * destination is down, so the sink gives up on the write instead of retrying it.
   */
  public void giveUpHeldWriteAtShutdown() {
    flusher.prepareForTermination(Instant.now().plus(Duration.ofSeconds(5)));
    flusher.executeScheduledFlush();
  }

  @Override
  public void terminate() {
    flusher.close();
  }

  private static final class DownDestinationFlusher
      extends AbstractBufferedFlusher<RecordFleakData> {

    DownDestinationFlusher() {
      super(
          null,
          null,
          "held-records-sink",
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
        List<Pair<RecordFleakData, RecordFleakData>> batch) {
      throw new IllegalStateException("destination down");
    }

    @Override
    protected void ensureCanWriteRecord(RecordFleakData record) {}

    @Override
    public void close() {
      stopFlushTimer();
    }
  }
}
