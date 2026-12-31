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
package io.fleak.zephflow.lib.commands.azureblobsink;

import static io.fleak.zephflow.lib.serdes.encode.EncodeTestSupport.encoding;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpResponse;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.models.BlobStorageException;
import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.execution.EffectOutcome;
import io.fleak.zephflow.api.execution.ExecutionHooks;
import io.fleak.zephflow.api.execution.ExecutionStoppedException;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.BoundedFlushException;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.serdes.encode.EncodingCompiler;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The flusher against a mocked container: blob naming, partial rejects, retries, bounded runs. */
class BatchAzureBlobFlusherTest {

  private static final String TEXT_LINE = "{\"type\":\"text\",\"framing\":{\"type\":\"line\"}}";
  private static final String JSON_LINES = "{\"type\":\"json\",\"mode\":\"lines\"}";
  private static final String MISSING_RAW =
      "Record validation failed: record has no string __raw__ field to write as text";
  private static final String REASON = "azure_blob_record_validation";
  private static final String UUID = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}";
  private static final ExecutionHooks BOUNDED_HOOKS =
      new ExecutionHooks(() -> {}, mock(ExecutionHooks.Effects.class), Runnable::run);

  private final BlobContainerClient container = mock(BlobContainerClient.class);
  private final Map<String, String> uploaded = new LinkedHashMap<>();
  private BatchAzureBlobFlusher flusher;

  @AfterEach
  void tearDown() throws Exception {
    if (flusher != null) {
      flusher.abort();
    }
  }

  /** Every upload succeeds and records the blob's name and content. */
  private void uploadsSucceed() {
    when(container.getBlobClient(anyString()))
        .thenAnswer(
            call -> {
              String name = call.getArgument(0);
              BlobClient blob = mock(BlobClient.class);
              doAnswer(
                      upload -> {
                        uploaded.put(
                            name, Files.readString(Path.of((String) upload.getArgument(0))));
                        return null;
                      })
                  .when(blob)
                  .uploadFromFile(anyString(), eq(true));
              return blob;
            });
  }

  private void uploadsFailWith(RuntimeException failure) {
    BlobClient blob = mock(BlobClient.class);
    doThrow(failure).when(blob).uploadFromFile(anyString(), eq(true));
    when(container.getBlobClient(anyString())).thenReturn(blob);
  }

  private BatchAzureBlobFlusher flusher(
      String prefix, String format, JobContext job, int batchSize) {
    return flusher(prefix, format, job, batchSize, null);
  }

  private BatchAzureBlobFlusher flusher(
      String prefix, String format, JobContext job, int batchSize, DlqWriter dlqWriter) {
    flusher =
        new BatchAzureBlobFlusher(
            new BatchAzureBlobFlusher.Target(
                container,
                prefix,
                EncodingCompiler.fileWriter(
                    encoding("[]", format), AzureBlobSinkConfigValidator.CAPABILITY),
                batchSize,
                60000),
            dlqWriter,
            job,
            "azure",
            mock(),
            mock(),
            mock()) {
          @Override
          protected long retryDelayMillis(int attempt) {
            return 1;
          }
        };
    flusher.initialize();
    return flusher;
  }

  /** A streaming flusher that flushes once {@code batchSize} records are buffered. */
  private BatchAzureBlobFlusher unbounded(String format, int batchSize) {
    return flusher("logs", format, JobContext.builder().build(), batchSize);
  }

  private BatchAzureBlobFlusher bounded() {
    return flusher(
        "logs", TEXT_LINE, JobContext.builder().executionHooks(BOUNDED_HOOKS).build(), 100);
  }

  private static RecordFleakData raw(String text) {
    return (RecordFleakData) FleakData.wrap(Map.of("__raw__", text));
  }

  private static final RecordFleakData BAD =
      (RecordFleakData) FleakData.wrap(Map.of("message", "no raw"));

  private static List<RecordFleakData> twoLinesAndOneBad() {
    return new ArrayList<>(List.of(raw("line 1"), BAD, raw("line 2")));
  }

  private static SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events(
      List<RecordFleakData> records) {
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    records.forEach(record -> events.add(record, record));
    return events;
  }

  @Test
  void aBatchLandsAsOneDatePartitionedBlobUnderThePrefix() throws Exception {
    uploadsSucceed();

    SimpleSinkCommand.FlushResult result =
        unbounded(JSON_LINES, 2)
            .flush(
                events(
                    List.of(
                        (RecordFleakData) FleakData.wrap(Map.of("a", 1)),
                        (RecordFleakData) FleakData.wrap(Map.of("a", 2)))),
                Map.of());

    String name = uploaded.keySet().iterator().next();
    assertEquals(
        List.of(2, 1, true, "{\"a\":1}\n{\"a\":2}"),
        List.of(
            result.successCount(),
            uploaded.size(),
            name.matches("logs/year=\\d{4}/month=\\d{2}/day=\\d{2}/" + UUID + "\\.[a-z]+"),
            uploaded.get(name)));
  }

  @Test
  void recordsStillBufferedAtCloseAreUploaded() throws Exception {
    uploadsSucceed();
    BatchAzureBlobFlusher buffering = unbounded(TEXT_LINE, 100);
    buffering.flush(events(List.of(raw("line 1"), raw("line 2"))), Map.of());
    assertTrue(uploaded.isEmpty(), "the batch is not full and the timer has not fired");

    buffering.close();
    flusher = null;

    assertEquals(List.of("line 1\nline 2\n"), List.copyOf(uploaded.values()));
  }

  @Test
  void aDlqWriterThatFailsToCloseDoesNotFailTheClose() throws Exception {
    DlqWriter dlqWriter = mock(DlqWriter.class);
    doThrow(new IOException("dlq store unreachable")).when(dlqWriter).close();
    BatchAzureBlobFlusher withDlq =
        flusher("logs", TEXT_LINE, JobContext.builder().build(), 1, dlqWriter);

    assertDoesNotThrow(withDlq::close);
    flusher = null;
    verify(dlqWriter).close();
  }

  @Test
  void anEmptyPrefixNamesBlobsFromTheContainerRoot() {
    assertTrue(
        flusher("", TEXT_LINE, JobContext.builder().build(), 1)
            .generateBlobNameBase()
            .matches("year=\\d{4}/month=\\d{2}/day=\\d{2}/" + UUID));
  }

  @Test
  void aRecordWithoutRawTextFailsAloneAndTheOthersUpload() throws Exception {
    uploadsSucceed();

    SimpleSinkCommand.FlushResult result =
        unbounded(TEXT_LINE, 3).flush(events(twoLinesAndOneBad()), Map.of());

    assertEquals(
        List.of(
            new SimpleSinkCommand.FlushResult(
                2, "line 1\nline 2\n".length(), List.of(new ErrorOutput(BAD, MISSING_RAW))),
            List.of("line 1\nline 2\n")),
        List.of(result, List.copyOf(uploaded.values())));
  }

  @Test
  void aBatchWithNoWritableRecordUploadsNothing() throws Exception {
    SimpleSinkCommand.FlushResult result =
        unbounded(TEXT_LINE, 1).flush(events(List.of(BAD)), Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(0, 0, List.of(new ErrorOutput(BAD, MISSING_RAW))),
        result);
    verify(container, never()).getBlobClient(anyString());
  }

  @Test
  void aFailedUploadIsRetried() throws Exception {
    AtomicInteger failures = new AtomicInteger(1);
    BlobClient blob = mock(BlobClient.class);
    doAnswer(
            call -> {
              if (failures.getAndDecrement() > 0) {
                throw new IllegalStateException("upload down");
              }
              return null;
            })
        .when(blob)
        .uploadFromFile(anyString(), eq(true));
    when(container.getBlobClient(anyString())).thenReturn(blob);

    SimpleSinkCommand.FlushResult result =
        unbounded(TEXT_LINE, 1).flush(events(List.of(raw("line 1"))), Map.of());

    assertEquals(1, result.successCount());
    verify(blob, times(2)).uploadFromFile(anyString(), eq(true));
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 400, 401, 403, 404, 408, 409, 412, 413, 429, 500, 503})
  void aReplayThatCannotUploadKeepsItsRecordsWhateverTheReason(int status) {
    uploadsFailWith(
        status == 0 ? new IllegalStateException("connection refused") : serviceFailure(status));
    BatchAzureBlobFlusher sink = unbounded(TEXT_LINE, 1);

    Exception thrown =
        assertThrows(Exception.class, () -> sink.flushNow(events(List.of(raw("a"))), Map.of()));

    assertTrue(sink.keepsForReplay(thrown));
  }

  @Test
  void anUploadFailureWithARejectedRecordCarriesItInTheDestinationFailure() {
    IllegalStateException down = new IllegalStateException("upload down");
    uploadsFailWith(down);
    BatchAzureBlobFlusher sink = unbounded(TEXT_LINE, 3);

    DestinationFailureException thrown =
        assertThrows(
            DestinationFailureException.class,
            () -> sink.flushNow(events(twoLinesAndOneBad()), Map.of()));

    assertEquals(
        List.of(List.of(new ErrorOutput(BAD, MISSING_RAW)), down),
        List.of(thrown.getRecordErrors(), thrown.getCause()));
  }

  @Test
  void aBoundedRunCountsABadRecordAsADefiniteFailure() throws Exception {
    uploadsSucceed();

    SimpleSinkCommand.FlushResult result =
        bounded().flushBounded(events(twoLinesAndOneBad()), Map.of(), BOUNDED_HOOKS);

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            2,
            "line 1\nline 2\n".length(),
            List.of(new ErrorOutput(BAD, MISSING_RAW)),
            EffectOutcome.counted(2, 2, 1, 0, 1, REASON)),
        result);
  }

  @Test
  void aBoundedUploadFailureReportsEveryRecordWithoutRetrying() throws Exception {
    uploadsFailWith(new IllegalStateException("upload down"));
    List<RecordFleakData> records = twoLinesAndOneBad();

    SimpleSinkCommand.FlushResult result =
        bounded().flushBounded(events(records), Map.of(), BOUNDED_HOOKS);

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0,
            0,
            List.of(
                new ErrorOutput(BAD, MISSING_RAW),
                new ErrorOutput(records.get(0), "Azure Blob upload failed"),
                new ErrorOutput(records.get(2), "Azure Blob upload failed")),
            EffectOutcome.counted(2, 0, 1, 2, 1, REASON)),
        result);
    verify(container, times(1)).getBlobClient(anyString());
  }

  @Test
  void aBoundedStopKeepsTheRejectedRecordAsADefiniteFailure() {
    ExecutionStoppedException stop = new ExecutionStoppedException("run stopped");
    uploadsFailWith(stop);
    BatchAzureBlobFlusher sink = bounded();

    BoundedFlushException thrown =
        assertThrows(
            BoundedFlushException.class,
            () -> sink.flushBounded(events(twoLinesAndOneBad()), Map.of(), BOUNDED_HOOKS));

    assertEquals(
        List.of(
            new SimpleSinkCommand.FlushResult(
                0,
                0,
                List.of(new ErrorOutput(BAD, MISSING_RAW)),
                EffectOutcome.counted(2, 0, 1, 2, 1, REASON)),
            stop),
        List.of(thrown.result(), thrown.getCause()));
  }

  private static BlobStorageException containerNotFound() {
    return serviceFailure(404);
  }

  private static BlobStorageException serviceFailure(int status) {
    HttpResponse response = mock(HttpResponse.class);
    when(response.getStatusCode()).thenReturn(status);
    when(response.getHeaders())
        .thenReturn(
            new HttpHeaders()
                .set(HttpHeaderName.fromString("x-ms-error-code"), "ContainerNotFound"));
    return new BlobStorageException(
        "Status code 404, The specified container does not exist at"
            + " https://collector.blob.core.windows.net/logs/2026/12/09/blob.txt",
        response,
        null);
  }

  @Test
  void anUploadFailureWithARejectedRecordNamesTheAzureErrorCodeInsteadOfItsMessage() {
    uploadsFailWith(containerNotFound());
    BatchAzureBlobFlusher sink = unbounded(TEXT_LINE, 3);

    DestinationFailureException thrown =
        assertThrows(
            DestinationFailureException.class,
            () -> sink.flushNow(events(twoLinesAndOneBad()), Map.of()));

    assertEquals("Azure Blob upload failed (ContainerNotFound, HTTP 404)", thrown.getMessage());
  }

  @Test
  void aBoundedUploadFailureNamesTheAzureErrorCodeInsteadOfItsMessage() throws Exception {
    uploadsFailWith(containerNotFound());
    List<RecordFleakData> records = twoLinesAndOneBad();

    SimpleSinkCommand.FlushResult result =
        bounded().flushBounded(events(records), Map.of(), BOUNDED_HOOKS);

    String failed = "Azure Blob upload failed (ContainerNotFound, HTTP 404)";
    assertEquals(
        List.of(
            new ErrorOutput(BAD, MISSING_RAW),
            new ErrorOutput(records.get(0), failed),
            new ErrorOutput(records.get(2), failed)),
        result.errorOutputList());
  }

  @Test
  void anUploadFailureWithoutARejectedRecordNamesTheAzureErrorCodeInsteadOfItsMessage()
      throws Exception {
    uploadsFailWith(containerNotFound());
    List<RecordFleakData> records = List.of(raw("line 1"), raw("line 2"));

    SimpleSinkCommand.FlushResult result = unbounded(TEXT_LINE, 2).flush(events(records), Map.of());

    String failed = "Azure Blob upload failed (ContainerNotFound, HTTP 404)";
    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0,
            0,
            List.of(
                ErrorOutput.undelivered(records.get(0), failed),
                ErrorOutput.undelivered(records.get(1), failed))),
        result);
  }

  @Test
  @Timeout(30)
  void aTemporaryDirectoryThatCannotBeWrittenHoldsTheBatchUntilItCan() throws Exception {
    uploadsSucceed();
    BatchAzureBlobFlusher sink = unbounded(TEXT_LINE, 100);
    sink.flush(events(List.of(raw("a"))), Map.of());
    DeliveryCheck delivery = sink.markDelivery();
    AtomicInteger refused = new AtomicInteger();
    FleakCounter failures = mock(FleakCounter.class);
    doAnswer(call -> refused.incrementAndGet()).when(failures).increase(anyLong(), anyMap());
    sink.countWriteFailuresOn(failures);
    Files.delete(sink.tempDirectory());
    Files.createFile(sink.tempDirectory());

    CompletableFuture<Void> flush = CompletableFuture.runAsync(sink::executeScheduledFlush);
    while (refused.get() < 10 && !flush.isDone()) Thread.sleep(5);
    assertFalse(delivery.isDelivered());
    Files.delete(sink.tempDirectory());
    flush.get(10, TimeUnit.SECONDS);

    assertTrue(delivery.isDelivered());
    assertEquals(List.of("a\n"), List.copyOf(uploaded.values()));
  }
}
