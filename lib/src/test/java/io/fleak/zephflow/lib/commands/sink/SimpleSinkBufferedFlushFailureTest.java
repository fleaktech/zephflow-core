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

import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_TAG_ENV;
import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_TAG_SERVICE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.ScalarSinkCommand;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** A buffered flush sends records of earlier writes too; only the current write's may fail it. */
class SimpleSinkBufferedFlushFailureTest {

  private final CountingCounter sinkErrors = new CountingCounter();
  private BufferedSink sink;

  @AfterEach
  void terminate() throws Exception {
    sink.terminate();
  }

  @Test
  void aFailedFlushFailsOnlyTheRecordsOfTheWriteThatTriggeredIt() {
    sink = new BufferedSink(new RejectingFlusher(3, record -> true));
    RecordFleakData first = record(1);
    RecordFleakData second = record(2);
    RecordFleakData third = record(3);

    write(first);
    write(second);
    ScalarSinkCommand.SinkResult result = write(third);

    assertEquals(1, result.getFailureEvents().size());
    assertSame(third, result.getFailureEvents().getFirst().inputEvent());
    assertEquals(
        List.of(first, second),
        result.getEarlierWriteFailureEvents().stream().map(ErrorOutput::inputEvent).toList());
    assertEquals(3, sinkErrors.total());
  }

  @Test
  void aWriteWhoseOwnRecordsWereDeliveredHasNoFailures() {
    RecordFleakData bad = record(1);
    sink = new BufferedSink(new RejectingFlusher(3, record -> record == bad));

    write(bad);
    write(record(2));
    ScalarSinkCommand.SinkResult result = write(record(3));

    assertTrue(result.getFailureEvents().isEmpty());
    assertSame(bad, result.getEarlierWriteFailureEvents().getFirst().inputEvent());
    assertEquals(1, sinkErrors.total());
  }

  @Test
  void anEarlierRecordEqualToACurrentOneIsStillAnEarlierRecord() {
    sink = new BufferedSink(new RejectingFlusher(2, record -> true));
    RecordFleakData earlier = record(7);
    RecordFleakData current = record(7);

    write(earlier);
    ScalarSinkCommand.SinkResult result = write(current);

    assertEquals(
        List.of(current), result.getFailureEvents().stream().map(ErrorOutput::inputEvent).toList());
    assertSame(current, result.getFailureEvents().getFirst().inputEvent());
    assertSame(earlier, result.getEarlierWriteFailureEvents().getFirst().inputEvent());
  }

  private ScalarSinkCommand.SinkResult write(RecordFleakData record) {
    return sink.writeToSink(List.of(record), "user", sink.getExecutionContext());
  }

  private static RecordFleakData record(int value) {
    return (RecordFleakData) FleakData.wrap(Map.of("value", value));
  }

  private interface Rejects {
    boolean test(RecordFleakData record);
  }

  /** Fails every send that holds a rejected record; the base class then isolates it. */
  private static final class RejectingFlusher extends AbstractBufferedFlusher<RecordFleakData> {
    private final int batchSize;
    private final Rejects rejects;

    RejectingFlusher(int batchSize, Rejects rejects) {
      super(
          null, null, "node", new CountingCounter(), new CountingCounter(), new CountingCounter());
      this.batchSize = batchSize;
      this.rejects = rejects;
    }

    @Override
    protected int getBatchSize() {
      return batchSize;
    }

    @Override
    protected long retryDelayMillis(int attempt) {
      return 0;
    }

    @Override
    protected SimpleSinkCommand.FlushResult doFlush(
        List<Pair<RecordFleakData, RecordFleakData>> batch) {
      if (batch.stream().anyMatch(pair -> rejects.test(pair.getLeft()))) {
        throw new IllegalArgumentException("record rejected");
      }
      return new SimpleSinkCommand.FlushResult(batch.size(), 0, List.of());
    }

    @Override
    protected void ensureCanWriteRecord(RecordFleakData record) {
      if (rejects.test(record)) {
        throw new IllegalArgumentException("record rejected");
      }
    }

    @Override
    public void close() {
      stopFlushTimer();
    }
  }

  private final class BufferedSink extends SimpleSinkCommand<RecordFleakData> {
    private final Flusher<RecordFleakData> flusher;

    BufferedSink(Flusher<RecordFleakData> flusher) {
      super("node", jobContext(), null, null);
      this.flusher = flusher;
      initialize(new MetricClientProvider.NoopMetricClientProvider());
    }

    @Override
    protected int batchSize() {
      return 100;
    }

    @Override
    public String commandName() {
      return "buffered";
    }

    @Override
    protected ExecutionContext createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      FleakCounter noop = new CountingCounter();
      return new SinkExecutionContext<>(
          flusher,
          (event, ts) -> event,
          SinkStoreForward.noop(),
          noop,
          noop,
          noop,
          noop,
          sinkErrors);
    }
  }

  private static JobContext jobContext() {
    return JobContext.builder()
        .otherProperties(new HashMap<>())
        .metricTags(Map.of(METRIC_TAG_SERVICE, "test", METRIC_TAG_ENV, "test"))
        .build();
  }

  private static final class CountingCounter implements FleakCounter {
    private final AtomicLong total = new AtomicLong();

    long total() {
      return total.get();
    }

    @Override
    public void increase(Map<String, String> additionalTags) {
      total.incrementAndGet();
    }

    @Override
    public void increase(long n, Map<String, String> additionalTags) {
      total.addAndGet(n);
    }
  }
}
