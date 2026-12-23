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
package io.fleak.zephflow.lib.commands.kinesissource;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;

import io.fleak.zephflow.api.metric.MetricClientProvider.NoopMetricClientProvider.NoopFleakCounter;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.source.SourceExecutionContext;
import io.fleak.zephflow.lib.serdes.decode.config.DecodingConfig;
import io.fleak.zephflow.lib.serdes.decode.config.FramingConfig;
import io.fleak.zephflow.lib.serdes.decode.config.TextFormatConfig;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import software.amazon.kinesis.lifecycle.events.InitializationInput;
import software.amazon.kinesis.lifecycle.events.ProcessRecordsInput;
import software.amazon.kinesis.retrieval.KinesisClientRecord;

class KinesisSourceCommandTest {
  static final int RECORD_COUNT = 100;
  static final DecodingConfig DECODING =
      new DecodingConfig(List.of(), new TextFormatConfig(null, new FramingConfig.Whole()));

  @Test
  void testFetcher() throws IOException {
    var records =
        IntStream.range(0, RECORD_COUNT)
            .mapToObj(
                i ->
                    KinesisClientRecord.builder()
                        .sequenceNumber(Integer.toString(i + 1))
                        .partitionKey("partition-" + i)
                        .data(ByteBuffer.wrap(("record-" + i).getBytes(UTF_8)))
                        .build())
            .toList();
    try (var fetcher = new KinesisSourceFetcher()) {
      var processor = fetcher.newShardRecordProcessor();
      processor.initialize(InitializationInput.builder().shardId("shard-1").build());
      processor.processRecords(
          ProcessRecordsInput.builder().records(records).checkpointer(mock()).build());
      var config =
          KinesisSourceDto.Config.builder()
              .applicationName("app")
              .streamName("stream")
              .regionStr("us-east-1")
              .decoding(DECODING)
              .build();
      var converter = KinesisSourceCommand.createRawDataConverter(config);
      var context =
          new SourceExecutionContext<>(
              fetcher,
              converter,
              null,
              new NoopFleakCounter(),
              new NoopFleakCounter(),
              new NoopFleakCounter(),
              null);
      List<RecordFleakData> output = new ArrayList<>();
      for (var message : fetcher.fetch()) {
        var result = converter.convert(message, context);
        assertNull(result.error());
        output.addAll(result.transformedData());
      }
      assertOutput(output);
    }
  }

  static void assertOutput(List<RecordFleakData> records) {
    assertEquals(RECORD_COUNT, records.size());
    Map<String, Object> first =
        records.stream()
            .map(RecordFleakData::unwrap)
            .filter(r -> "record-0".equals(r.get("__raw__")))
            .findFirst()
            .orElseThrow();
    assertEquals(
        Set.of("__raw__", "kinesis_partition_key", "kinesis_sequence_number", "kinesis_hash_key"),
        first.keySet());
  }
}
