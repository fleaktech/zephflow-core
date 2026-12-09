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
package io.fleak.zephflow.lib.commands.zerobussink;

import static org.junit.jupiter.api.Assertions.*;

import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand.FlushResult;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand.Flusher;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand.PreparedInputEvents;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand.SinkCounters;
import io.fleak.zephflow.lib.commands.sink.SinkStoreForward;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ZerobusSinkStoreForwardReplayTest {

  private static final RecordFleakData ACCEPTED = (RecordFleakData) FleakData.wrap(Map.of("id", 1));
  private static final RecordFleakData REJECTED = (RecordFleakData) FleakData.wrap(Map.of("id", 2));

  @TempDir Path storeDir;
  private final AtomicLong sinkErrors = new AtomicLong();
  private final AtomicLong delivered = new AtomicLong();
  private final List<Map<String, Object>> flushed = new CopyOnWriteArrayList<>();

  @Test
  void aRecordTheTableRejectsOnReplayIsCountedAsASinkError() throws Exception {
    try (SinkStoreForward storeForward = storeForward(new RejectingTheSecondRecord())) {
      storeForward.offer(List.of(ACCEPTED, REJECTED));

      await(() -> !storeForward.isBuffering());
    }

    ZerobusMessageProcessor preprocessor = new ZerobusMessageProcessor();
    assertEquals(
        new Replay(
            List.of(preprocessor.preprocess(ACCEPTED, 0), preprocessor.preprocess(REJECTED, 0)),
            1,
            1),
        new Replay(flushed, delivered.get(), sinkErrors.get()));
  }

  private record Replay(List<Map<String, Object>> flushed, long delivered, long sinkErrors) {}

  private SinkStoreForward storeForward(Flusher<Map<String, Object>> flusher) {
    ZerobusSinkDto.Config config =
        ZerobusSinkDto.Config.builder()
            .storeAndForwardEnabled(true)
            .localStorePath(storeDir.toString())
            .forwardRetryIntervalMillis(50)
            .build();
    FleakCounter ignored = new MetricClientProvider.NoopMetricClientProvider.NoopFleakCounter();
    return new ZerobusSinkCommand("replay_node", TestUtils.JOB_CONTEXT, null, null)
        .createStoreForward(
            new MetricClientProvider.NoopMetricClientProvider(),
            TestUtils.JOB_CONTEXT,
            config,
            "replay_node",
            flusher,
            new ZerobusMessageProcessor(),
            new SinkCounters(
                ignored, ignored, new Counting(delivered), ignored, new Counting(sinkErrors)));
  }

  private final class RejectingTheSecondRecord implements Flusher<Map<String, Object>> {
    @Override
    public FlushResult flush(
        PreparedInputEvents<Map<String, Object>> events, Map<String, String> metricTags) {
      flushed.addAll(events.preparedList());
      return new FlushResult(1, 8, List.of(new ErrorOutput(REJECTED, "schema mismatch")));
    }

    @Override
    public void close() {}
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      Thread.sleep(20);
    }
    fail("condition not met within timeout");
  }

  private record Counting(AtomicLong count) implements FleakCounter {
    @Override
    public void increase(Map<String, String> additionalTags) {
      count.incrementAndGet();
    }

    @Override
    public void increase(long n, Map<String, String> additionalTags) {
      count.addAndGet(n);
    }
  }
}
