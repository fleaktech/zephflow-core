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
package io.fleak.zephflow.lib.commands.s3;

import static io.fleak.zephflow.lib.serdes.encode.EncodeTestSupport.encoding;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.commands.sink.BlobFileWriter;
import io.fleak.zephflow.lib.commands.sink.ParquetBlobFileWriter;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.serdes.encode.EncodingCompiler;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.GZIPInputStream;
import org.junit.jupiter.api.*;
import org.testcontainers.junit.jupiter.Testcontainers;
import software.amazon.awssdk.services.s3.model.*;

@Testcontainers
class BatchS3FlusherFormatTest extends BatchS3FlusherTestSupport {
  @Test
  void testParquetFileWriter() throws Exception {
    Map<String, Object> avroSchema =
        Map.of(
            "type", "record",
            "name", "TestRecord",
            "fields",
                List.of(
                    Map.of("name", "id", "type", "int"), Map.of("name", "name", "type", "string")));

    BlobFileWriter<RecordFleakData> parquetWriter = new ParquetBlobFileWriter(avroSchema);
    AwsClientFactory.S3TransferResources s3TransferResources = createS3TransferResources();

    flusher =
        new BatchS3Flusher(
            s3TransferResources,
            BUCKET_NAME,
            KEY_NAME,
            parquetWriter,
            5,
            60000,
            null,
            null,
            null,
            sinkOutputCounter,
            outputSizeCounter,
            sinkErrorCounter);
    flusher.initialize();

    for (int i = 0; i < 5; i++) {
      Map<String, Object> data = new HashMap<>();
      data.put("id", i);
      data.put("name", "test" + i);
      RecordFleakData record = (RecordFleakData) FleakData.wrap(data);
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
          new SimpleSinkCommand.PreparedInputEvents<>();
      events.add(record, record);
      var result = flusher.flush(events, Map.of());
      if (i == 4) assertEquals(5, result.successCount());
    }

    await(() -> !listS3Objects().isEmpty());

    List<String> objectKeys = listS3Objects();
    assertEquals(1, objectKeys.size());
    assertTrue(objectKeys.get(0).endsWith(".parquet"));
  }

  private BatchS3Flusher createTextFlusher(String compression, int batchSize) {
    return new BatchS3Flusher(
        createS3TransferResources(),
        BUCKET_NAME,
        KEY_NAME,
        EncodingCompiler.fileWriter(
            encoding(compression, TEXT_LINE), S3SinkConfigValidator.CAPABILITY),
        batchSize,
        60000,
        null,
        null,
        null,
        sinkOutputCounter,
        outputSizeCounter,
        sinkErrorCounter);
  }

  @Test
  void textLinesUploadAsOneTxtObject() throws Exception {
    List<String> lines = asaLines(3);
    flusher = createTextFlusher("[]", 3);
    flusher.initialize();

    SimpleSinkCommand.FlushResult result =
        flusher.flush(
            events(lines.stream().map(BatchS3FlusherTestSupport::raw).toList()), Map.of());

    String content = String.join("\n", lines) + "\n";
    List<String> keys = listS3Objects();
    assertEquals(
        List.of(
            new SimpleSinkCommand.FlushResult(3, content.length(), List.of()), 1, true, content),
        List.of(
            result,
            keys.size(),
            keys.getFirst().endsWith(".txt"),
            new String(readObject(keys.getFirst()), StandardCharsets.UTF_8)));
  }

  @Test
  void gzippedTextUploadsAsTxtGz() throws Exception {
    List<String> lines = asaLines(2);
    flusher = createTextFlusher("[\"gzip\"]", 2);
    flusher.initialize();

    flusher.flush(events(lines.stream().map(BatchS3FlusherTestSupport::raw).toList()), Map.of());

    String key = listS3Objects().getFirst();
    try (GZIPInputStream in = new GZIPInputStream(new ByteArrayInputStream(readObject(key)))) {
      assertEquals(
          List.of(true, String.join("\n", lines) + "\n"),
          List.of(key.endsWith(".txt.gz"), new String(in.readAllBytes(), StandardCharsets.UTF_8)));
    }
  }

  @Test
  void aRecordWithoutRawTextFailsAloneAndTheOthersUpload() throws Exception {
    List<String> lines = asaLines(9);
    List<RecordFleakData> records =
        new ArrayList<>(lines.stream().map(BatchS3FlusherTestSupport::raw).toList());
    RecordFleakData bad = (RecordFleakData) FleakData.wrap(Map.of("message", "no raw"));
    records.add(4, bad);
    flusher = createTextFlusher("[]", 10);
    flusher.initialize();

    SimpleSinkCommand.FlushResult result = flusher.flush(events(records), Map.of());

    String content = String.join("\n", lines) + "\n";
    List<String> keys = listS3Objects();
    assertEquals(
        List.of(
            new SimpleSinkCommand.FlushResult(
                9, content.length(), List.of(new ErrorOutput(bad, MISSING_RAW))),
            1,
            content),
        List.of(
            result, keys.size(), new String(readObject(keys.getFirst()), StandardCharsets.UTF_8)));
  }

  @Test
  void aBatchWithNoRawTextUploadsNothing() throws Exception {
    List<RecordFleakData> records =
        List.of(
            (RecordFleakData) FleakData.wrap(Map.of("a", 1)),
            (RecordFleakData) FleakData.wrap(Map.of("__raw__", 2)));
    flusher = createTextFlusher("[]", 2);
    flusher.initialize();

    SimpleSinkCommand.FlushResult result = flusher.flush(events(records), Map.of());

    assertEquals(
        List.of(
            new SimpleSinkCommand.FlushResult(
                0,
                0,
                List.of(
                    new ErrorOutput(records.get(0), MISSING_RAW),
                    new ErrorOutput(records.get(1), MISSING_RAW))),
            List.of()),
        List.of(result, listS3Objects()));
  }
}
