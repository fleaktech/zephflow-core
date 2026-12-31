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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/** Records a job with {@code SINK_SPILL_AFTER_MS} left on disk, and the metrics of their replay. */
public final class ParkedRecords {
  public static final String NODE_ID = "sink";

  private final Path directory;
  private final Map<String, Serializable> properties;
  private final Map<String, AtomicLong> counts = new ConcurrentHashMap<>();
  private final MetricClientProvider metrics = mock(MetricClientProvider.class);

  public ParkedRecords(Path directory, Map<String, Serializable> properties) {
    this.directory = directory;
    this.properties = properties;
    when(metrics.counter(anyString(), anyMap()))
        .thenAnswer(
            call -> {
              AtomicLong count =
                  counts.computeIfAbsent(call.getArgument(0), ignored -> new AtomicLong());
              return new FleakCounter() {
                @Override
                public void increase(Map<String, String> tags) {
                  count.incrementAndGet();
                }

                @Override
                public void increase(long n, Map<String, String> tags) {
                  count.addAndGet(n);
                }
              };
            });
  }

  public JobContext jobContext() {
    Map<String, Serializable> all = new HashMap<>(properties);
    all.put(JobContext.STORE_FORWARD_DIR, directory.toString());
    all.put(JobContext.SINK_SPILL_AFTER_MS, "60000");
    return JobContext.builder()
        .otherProperties(all)
        .metricTags(Map.of("service", "test", "env", "unit"))
        .build();
  }

  public MetricClientProvider metrics() {
    return metrics;
  }

  public long count(String metric) {
    AtomicLong count = counts.get(metric);
    return count == null ? 0 : count.get();
  }

  public void park(List<RecordFleakData> records) {
    try (ChronicleStoreForward store =
        new ChronicleStoreForward(
            new ChronicleStoreForward.Config(
                StoreForwardPaths.resolve(null, jobContext(), NODE_ID), 1_000_000, 50, 10, NODE_ID),
            failure -> false,
            null,
            null,
            null)) {
      assertEquals(records.size(), store.offer(records));
    }
  }

  public static SinkStoreForward storeOf(SimpleSinkCommand<?> sink) {
    return ((SinkExecutionContext<?>) sink.getExecutionContext()).storeForward();
  }

  public static void awaitDrained(SimpleSinkCommand<?> sink) throws InterruptedException {
    await(() -> !storeOf(sink).isBuffering());
  }

  public static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(40).toNanos();
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out");
      Thread.sleep(10);
    }
  }

  /**
   * A store of {@code maxBytes} in front of the sink's own flusher, wired as the spill buffer is,
   * whose size limit is too large to reach in a test.
   */
  @SuppressWarnings("unchecked")
  public ChronicleStoreForward smallStoreFor(SimpleSinkCommand<?> sink, long maxBytes) {
    SinkExecutionContext<Object> context =
        (SinkExecutionContext<Object>) sink.getExecutionContext();
    AbstractBufferedFlusher<Object> flusher = (AbstractBufferedFlusher<Object>) context.flusher();
    ChronicleStoreForward store =
        new ChronicleStoreForward(
            new ChronicleStoreForward.Config(directory.resolve("small"), maxBytes, 50, 10, NODE_ID),
            flusher::keepsForReplay,
            null,
            null,
            null);
    store.start(
        flusher.replayTarget(
            context.messagePreProcessor(),
            context.sinkOutputCounter(),
            context.outputSizeCounter(),
            context.sinkErrorCounter(),
            context.errorCounter()));
    return store;
  }

  /** Makes the disk refuse new files in {@code directory}, as a full one does. */
  public static void refuseWrites(Path directory, boolean refuse) throws Exception {
    Files.setPosixFilePermissions(
        directory, PosixFilePermissions.fromString(refuse ? "r-xr-xr-x" : "rwxr-xr-x"));
    assumeTrue(Files.isWritable(directory) != refuse, "permissions do not bind this user");
  }
}
