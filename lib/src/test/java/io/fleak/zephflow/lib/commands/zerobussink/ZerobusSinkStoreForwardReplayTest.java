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
import static org.mockito.Mockito.*;

import com.databricks.zerobus.NonRetriableException;
import com.databricks.zerobus.ZerobusProtoStream;
import com.databricks.zerobus.ZerobusSdk;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand.SinkCounters;
import io.fleak.zephflow.lib.commands.sink.SinkStoreForward;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentMatchers;

class ZerobusSinkStoreForwardReplayTest {

  private static final Map<String, Object> SCHEMA =
      Map.of(
          "type",
          "record",
          "name",
          "Row",
          "fields",
          List.of(Map.of("name", "id", "type", "int"), Map.of("name", "name", "type", "string")));
  private static final RecordFleakData VALID =
      (RecordFleakData) FleakData.wrap(Map.of("id", 1, "name", "a"));
  private static final RecordFleakData MISSING_ID =
      (RecordFleakData) FleakData.wrap(Map.of("name", "b"));

  @TempDir Path storeDir;
  private final AtomicLong delivered = new AtomicLong();
  private final AtomicLong sinkErrors = new AtomicLong();
  private final AtomicLong acceptedWrites = new AtomicLong();
  private ZerobusProtoStream stream;

  @BeforeEach
  void setUp() throws Exception {
    stream = mock(ZerobusProtoStream.class);
    when(stream.ingestRecordsOffset(ArgumentMatchers.<byte[]>anyList()))
        .thenAnswer(invocation -> Optional.of(acceptedWrites.incrementAndGet()));
  }

  @Test
  void aRecordThatFailsEncodingOnReplayIsCountedAsASinkError() throws Exception {
    replay(List.of(VALID, MISSING_ID));

    assertEquals(new Replay(1, 1, 1), replayed());
  }

  @Test
  void aChunkWhoseRecordsAllFailEncodingOnReplayIsCountedAsSinkErrors() throws Exception {
    replay(List.of(MISSING_ID, MISSING_ID));

    assertEquals(new Replay(0, 0, 2), replayed());
  }

  @Test
  void aChunkTheTableRefusesOnReplayStaysStoredUntilDelivered() throws Exception {
    doThrow(new NonRetriableException("permission denied"))
        .doAnswer(invocation -> Optional.of(acceptedWrites.incrementAndGet()))
        .when(stream)
        .ingestRecordsOffset(ArgumentMatchers.<byte[]>anyList());

    replay(List.of(VALID, VALID));

    assertEquals(new Replay(1, 2, 0), replayed());
  }

  private record Replay(long acceptedWrites, long delivered, long sinkErrors) {}

  private Replay replayed() {
    return new Replay(acceptedWrites.get(), delivered.get(), sinkErrors.get());
  }

  private void replay(List<RecordFleakData> records) throws Exception {
    ZerobusSinkFlusher flusher =
        new ZerobusSinkFlusher(
            "c.s.t",
            mock(ZerobusSdk.class),
            stream,
            AvroToProtoDescriptorConverter.parseAvro(SCHEMA),
            AvroToProtoDescriptorConverter.toDescriptor(
                AvroToProtoDescriptorConverter.toDescriptorProto(SCHEMA, "c.s.t")),
            null);
    ZerobusSinkDto.Config config =
        ZerobusSinkDto.Config.builder()
            .storeAndForwardEnabled(true)
            .localStorePath(storeDir.toString())
            .forwardRetryIntervalMillis(50)
            .build();
    FleakCounter ignored = new MetricClientProvider.NoopMetricClientProvider.NoopFleakCounter();
    try (SinkStoreForward storeForward =
        new ZerobusSinkCommand("replay_node", TestUtils.JOB_CONTEXT, null, null)
            .createStoreForward(
                new MetricClientProvider.NoopMetricClientProvider(),
                TestUtils.JOB_CONTEXT,
                config,
                "replay_node",
                flusher,
                new ZerobusMessageProcessor(),
                new SinkCounters(
                    ignored,
                    ignored,
                    new Counting(delivered),
                    ignored,
                    new Counting(sinkErrors)))) {
      storeForward.offer(records);

      await(() -> !storeForward.isBuffering());
    }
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
