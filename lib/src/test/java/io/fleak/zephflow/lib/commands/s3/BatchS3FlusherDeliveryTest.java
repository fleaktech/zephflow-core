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
import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.commands.sink.BlobFileWriter;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.serdes.encode.EncodingCompiler;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.*;
import org.testcontainers.junit.jupiter.Testcontainers;
import software.amazon.awssdk.services.s3.model.*;

@Testcontainers
class BatchS3FlusherDeliveryTest extends BatchS3FlusherTestSupport {
  private BatchS3Flusher createFlusher(int batchSize, long flushIntervalMs) {
    return createFlusher(KEY_NAME, batchSize, flushIntervalMs);
  }

  private BatchS3Flusher createFlusher(String keyName, int batchSize, long flushIntervalMs) {
    AwsClientFactory.S3TransferResources s3TransferResources = createS3TransferResources();
    BlobFileWriter<RecordFleakData> fileWriter =
        EncodingCompiler.fileWriter(
            encoding("[]", "{\"type\":\"json\",\"mode\":\"lines\"}"),
            S3SinkConfigValidator.CAPABILITY);

    return new BatchS3Flusher(
        s3TransferResources,
        BUCKET_NAME,
        keyName,
        fileWriter,
        batchSize,
        flushIntervalMs,
        null,
        null,
        null,
        sinkOutputCounter,
        outputSizeCounter,
        sinkErrorCounter) {
      @Override
      protected void beforeWrite() {
        super.beforeWrite();
        writeThread = Thread.currentThread();
      }
    };
  }

  @Test
  void testFlushOnBatchSize() throws Exception {
    int batchSize = 5;
    flusher = createFlusher(batchSize, 60000);
    flusher.initialize();

    for (int i = 0; i < batchSize; i++) {
      Map<String, Object> data = new HashMap<>();
      data.put("id", i);
      data.put("name", "test" + i);
      RecordFleakData record = (RecordFleakData) FleakData.wrap(data);
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
          new SimpleSinkCommand.PreparedInputEvents<>();
      events.add(record, record);
      var result = flusher.flush(events, Map.of());
      if (i == batchSize - 1) assertEquals(batchSize, result.successCount());
    }

    await(() -> !listS3Objects().isEmpty());

    List<String> objectKeys = listS3Objects();
    assertEquals(1, objectKeys.size());
  }

  @Test
  void testFlushOnTimerInterval() throws Exception {
    int batchSize = 100;
    long flushIntervalMs = 1000;
    flusher = createFlusher(batchSize, flushIntervalMs);
    flusher.initialize();

    List<RecordFleakData> records = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      records.add((RecordFleakData) FleakData.wrap(Map.of("id", i, "name", "test" + i)));
    }
    flusher.flush(events(records), Map.of());

    await(() -> !listS3Objects().isEmpty());

    List<String> objectKeys = listS3Objects();
    assertEquals(1, objectKeys.size());
    List<String> lines =
        new String(readObject(objectKeys.getFirst()), StandardCharsets.UTF_8).lines().toList();
    assertEquals(3, lines.size());
    for (int i = 0; i < 3; i++) {
      assertEquals(
          OBJECT_MAPPER.valueToTree(Map.of("id", i, "name", "test" + i)),
          OBJECT_MAPPER.readTree(lines.get(i)));
    }
  }

  @Test
  void recordsCountAsDeliveredOnlyOnceTheyAreInS3() throws Exception {
    flusher = createFlusher(100, 600_000);
    flusher.initialize();
    List<RecordFleakData> records = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      records.add((RecordFleakData) FleakData.wrap(Map.of("id", i)));
    }
    flusher.flush(events(records), Map.of());

    var delivery = flusher.markDelivery();

    assertFalse(delivery.isDelivered(), "the records are only in memory");
    assertTrue(listS3Objects().isEmpty());
    delivery.awaitDelivered();
    assertTrue(delivery.isDelivered());
    assertEquals(1, listS3Objects().size(), "a source may commit now, so the records are in S3");
  }

  /**
   * A timer-driven flush never returns its FlushResult to SimpleSinkCommand, so reportMetrics is
   * the only thing that can count it. Before reportMetrics was implemented here, these flushes
   * uploaded to S3 and reported nothing.
   */
  @Test
  void timerFlushReportsOutputSizeAndCount() throws Exception {
    flusher = createFlusher(100, 60000);
    flusher.initialize();

    for (int i = 0; i < 3; i++) {
      Map<String, Object> data = new HashMap<>();
      data.put("id", i);
      data.put("name", "test" + i);
      RecordFleakData record = (RecordFleakData) FleakData.wrap(data);
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
          new SimpleSinkCommand.PreparedInputEvents<>();
      events.add(record, record);
      flusher.flush(events, Map.of());
    }

    // Buffer is below the batch size, so nothing has been reported yet.
    verify(outputSizeCounter, never()).increase(anyLong(), anyMap());

    flusher.executeScheduledFlush();

    verify(sinkOutputCounter).increase(eq(3L), anyMap());
    verify(outputSizeCounter).increase(longThat(size -> size > 0), anyMap());
  }

  /**
   * A batch-size-triggered flush returns its FlushResult to SimpleSinkCommand, which counts it. The
   * flusher must not also report it, or every inline flush is counted twice.
   */
  @Test
  void inlineFlushDoesNotDoubleReport() throws Exception {
    flusher = createFlusher(1, 60000);
    flusher.initialize();

    Map<String, Object> data = Map.of("id", 1, "name", "test");
    RecordFleakData record = (RecordFleakData) FleakData.wrap(data);
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    events.add(record, record);

    SimpleSinkCommand.FlushResult result = flusher.flush(events, Map.of());

    // The size comes back on the result for SimpleSinkCommand to count...
    assertEquals(1, result.successCount());
    assertTrue(result.flushedDataSize() > 0);
    // ...and must not be reported a second time by the flusher itself.
    verify(outputSizeCounter, never()).increase(anyLong(), anyMap());
    verify(sinkOutputCounter, never()).increase(anyLong(), anyMap());
  }

  @Test
  void testS3ObjectKeyFormat() throws Exception {
    int batchSize = 1;
    flusher = createFlusher(batchSize, 60000);
    flusher.initialize();

    Map<String, Object> data = Map.of("id", 1, "name", "test");
    RecordFleakData record = (RecordFleakData) FleakData.wrap(data);
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    events.add(record, record);
    assertEquals(1, flusher.flush(events, Map.of()).successCount());

    await(() -> !listS3Objects().isEmpty());

    List<String> objectKeys = listS3Objects();
    assertEquals(1, objectKeys.size());

    String objectKey = objectKeys.get(0);
    String expectedPattern =
        KEY_NAME
            + "/year=\\d{4}/month=\\d{2}/day=\\d{2}/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\\.jsonl";
    assertTrue(objectKey.matches(expectedPattern), "Key: " + objectKey);
  }

  @Test
  void testFlusherClose_flushesRemainingData() throws Exception {
    int batchSize = 100;
    flusher = createFlusher(batchSize, 60000);
    flusher.initialize();

    for (int i = 0; i < 3; i++) {
      Map<String, Object> data = new HashMap<>();
      data.put("id", i);
      data.put("name", "test" + i);
      RecordFleakData record = (RecordFleakData) FleakData.wrap(data);
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
          new SimpleSinkCommand.PreparedInputEvents<>();
      events.add(record, record);
      flusher.flush(events, Map.of());
    }

    var delivery = flusher.markDelivery();
    assertFalse(delivery.isDelivered());
    flusher.close();
    flusher = null;
    assertTrue(delivery.isDelivered());
    // An in-flight timer upload could also leave the delivery pending just before close.
    assertSame(Thread.currentThread(), writeThread, "close must perform the upload");

    await(() -> !listS3Objects().isEmpty());

    List<String> objectKeys = listS3Objects();
    assertEquals(1, objectKeys.size());
  }

  @SuppressWarnings("unchecked")
  @Test
  void testScheduledFlushFailureIsCountedWithoutDeadLettering() throws Exception {
    DlqWriter mockDlqWriter = mock(DlqWriter.class);
    BlobFileWriter<RecordFleakData> mockFileWriter = mock(BlobFileWriter.class);
    when(mockFileWriter.getFileExtension()).thenReturn("jsonl");
    when(mockFileWriter.writeToTempFiles(anyList(), any()))
        .thenThrow(new RuntimeException("S3 upload error"));

    AwsClientFactory.S3TransferResources s3TransferResources = createS3TransferResources();
    BatchS3Flusher dlqFlusher =
        new BatchS3Flusher(
            s3TransferResources,
            BUCKET_NAME,
            KEY_NAME,
            mockFileWriter,
            100,
            60000,
            mockDlqWriter,
            null,
            "s3-test-node",
            sinkOutputCounter,
            outputSizeCounter,
            sinkErrorCounter);
    dlqFlusher.initialize();

    Map<String, Object> data = Map.of("id", 1, "name", "test");
    RecordFleakData record = (RecordFleakData) FleakData.wrap(data);
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    events.add(record, record);
    dlqFlusher.flush(events, Map.of());

    dlqFlusher.executeScheduledFlush();

    verify(sinkErrorCounter).increase(1L, Map.of());
    verify(mockDlqWriter, never()).writeToDlq(anyLong(), any(), any(), any());
    dlqFlusher.close();
  }

  @SuppressWarnings("unchecked")
  @Test
  void testScheduledFlushFailureReportsSinkErrors() throws Exception {
    BlobFileWriter<RecordFleakData> mockFileWriter = mock(BlobFileWriter.class);
    when(mockFileWriter.getFileExtension()).thenReturn("jsonl");
    when(mockFileWriter.writeToTempFiles(anyList(), any()))
        .thenThrow(new RuntimeException("S3 upload error"));

    AwsClientFactory.S3TransferResources s3TransferResources = createS3TransferResources();
    BatchS3Flusher failingFlusher =
        new BatchS3Flusher(
            s3TransferResources,
            BUCKET_NAME,
            KEY_NAME,
            mockFileWriter,
            100,
            60000,
            null,
            null,
            "s3-test-node",
            sinkOutputCounter,
            outputSizeCounter,
            sinkErrorCounter);
    failingFlusher.initialize();

    for (int i = 0; i < 2; i++) {
      RecordFleakData record = (RecordFleakData) FleakData.wrap(Map.of("id", i));
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
          new SimpleSinkCommand.PreparedInputEvents<>();
      events.add(record, record);
      failingFlusher.flush(events, Map.of());
    }

    failingFlusher.executeScheduledFlush();

    verify(sinkErrorCounter).increase(eq(2L), anyMap());
    failingFlusher.close();
  }

  @SuppressWarnings("unchecked")
  @Test
  void closeFlushFailureReportsSinkErrors() throws Exception {
    // A run with fewer records than batchSize writes them all at close; losing them there must
    // still count as sink errors, or the run summary reports a clean run.
    BlobFileWriter<RecordFleakData> mockFileWriter = mock(BlobFileWriter.class);
    when(mockFileWriter.getFileExtension()).thenReturn("jsonl");
    when(mockFileWriter.writeToTempFiles(anyList(), any()))
        .thenThrow(new RuntimeException("Access Denied"));

    BatchS3Flusher failingFlusher =
        new BatchS3Flusher(
            createS3TransferResources(),
            BUCKET_NAME,
            KEY_NAME,
            mockFileWriter,
            100,
            60000,
            null,
            null,
            "s3-test-node",
            sinkOutputCounter,
            outputSizeCounter,
            sinkErrorCounter);
    failingFlusher.initialize();

    for (int i = 0; i < 3; i++) {
      RecordFleakData record = (RecordFleakData) FleakData.wrap(Map.of("id", i));
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
          new SimpleSinkCommand.PreparedInputEvents<>();
      events.add(record, record);
      failingFlusher.flush(events, Map.of());
    }

    failingFlusher.close();

    verify(sinkErrorCounter).increase(eq(3L), anyMap());
    verify(sinkErrorCounter)
        .recordErrorSample("S3 sink could not write the batch to a temporary file");
  }
}
