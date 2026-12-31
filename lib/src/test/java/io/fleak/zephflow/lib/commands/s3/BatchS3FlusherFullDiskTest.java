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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.DeliveryNotConfirmedException;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.commands.sink.AbstractBufferedFlusher;
import io.fleak.zephflow.lib.commands.sink.BlobFileWriter;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.SinkStoreForward;
import io.fleak.zephflow.lib.parquet.InvalidRecordException;
import io.fleak.zephflow.lib.serdes.encode.EncodingCompiler;
import io.fleak.zephflow.lib.utils.BoundedLogCapture;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.transfer.s3.S3TransferManager;
import software.amazon.awssdk.transfer.s3.model.CompletedFileUpload;
import software.amazon.awssdk.transfer.s3.model.FileUpload;
import software.amazon.awssdk.transfer.s3.model.UploadFileRequest;

/** A worker whose disk is full keeps the batch until its temporary file can be written. */
@Timeout(30)
class BatchS3FlusherFullDiskTest {

  private final AtomicInteger refusedWrites = new AtomicInteger();
  private final AtomicInteger writeFailures = new AtomicInteger();
  private final List<Path> partialFiles = new CopyOnWriteArrayList<>();
  private final List<String> uploaded = new CopyOnWriteArrayList<>();
  private final FleakCounter sinkErrors = mock(FleakCounter.class);
  private final S3TransferManager manager = mock(S3TransferManager.class);
  private volatile boolean diskFull = true;
  private volatile Exception refusal = new IOException("No space left on device");
  private BatchS3Flusher sink;

  @AfterEach
  void close() throws Exception {
    sink.abort();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theBatchWaitsForSpaceAndIsThenDelivered(boolean withStore) throws Exception {
    SinkStoreForward store = withStore ? mock(SinkStoreForward.class) : SinkStoreForward.noop();
    sink = flusher(store);
    sink.flush(events(raw("a"), raw("b")), Map.of());
    DeliveryCheck delivery = sink.markDelivery();
    CompletableFuture<Void> flush = CompletableFuture.runAsync(sink::executeScheduledFlush);

    // More than the attempts a batch that cannot be delivered gets
    await(() -> refusedWrites.get() > 10);
    assertFalse(delivery.isDelivered(), "the source would commit past records that are nowhere");
    assertEquals(List.of(), partialFiles.stream().filter(Files::exists).skip(1).toList());

    diskFull = false;
    flush.get(10, TimeUnit.SECONDS);

    assertTrue(delivery.isDelivered());
    assertEquals(List.of("a\nb\n"), uploaded);
    assertEquals(refusedWrites.get(), writeFailures.get());
    assertEquals(List.of(), partialFiles.stream().filter(Files::exists).toList());
    verify(sinkErrors, never()).increase(anyLong(), anyMap());
    if (withStore) verify(store, never()).offer(any());
  }

  @Test
  void aRecordThatCannotBeWrittenIsStillRejectedOnceThereIsSpace() throws Exception {
    sink = flusher(SinkStoreForward.noop());
    RecordFleakData bad = (RecordFleakData) FleakData.wrap(Map.of("message", "no raw"));
    sink.attributeWritesTo(List.of(bad));
    sink.flush(events(raw("a"), bad), Map.of());
    sink.attributeWritesTo(null);
    CompletableFuture<Void> flush = CompletableFuture.runAsync(sink::executeScheduledFlush);
    await(() -> refusedWrites.get() > 10);

    diskFull = false;
    flush.get(10, TimeUnit.SECONDS);

    assertEquals(List.of("a\n"), uploaded);
    assertEquals(1, sink.takeRejectedWrites().size());
  }

  @Test
  void aStopWhileTheDiskIsFullEndsAtOnceWithTheBatchUndelivered() throws Exception {
    sink = flusher(SinkStoreForward.noop());
    sink.flush(events(raw("a")), Map.of());
    DeliveryCheck delivery = sink.markDelivery();
    CompletableFuture<Void> flush = CompletableFuture.runAsync(sink::executeScheduledFlush);
    await(() -> refusedWrites.get() > 10);

    sink.prepareForTermination(Instant.now().plus(Duration.ofMinutes(1)));
    flush.get(5, TimeUnit.SECONDS);

    assertFalse(delivery.isDelivered());
    assertThrows(DeliveryNotConfirmedException.class, delivery::awaitDelivered);
  }

  static Stream<Arguments> refusals() {
    UncheckedIOException wrapped = new UncheckedIOException(new IOException("Disk quota exceeded"));
    InvalidRecordException onClose = new InvalidRecordException("value");
    onClose.addSuppressed(new IOException("No space left on device"));
    return Stream.of(
        arguments(new IOException("No space left on device"), "No space left on device"),
        arguments(new AccessDeniedException("/tmp/x"), "AccessDeniedException: /tmp/x"),
        arguments(wrapped, "Disk quota exceeded"),
        arguments(onClose, "No space left on device"));
  }

  @ParameterizedTest
  @MethodSource("refusals")
  void theRetryLogNamesWhyTheFileCannotBeWritten(Exception failure, String cause) throws Exception {
    refusal = failure;
    sink = flusher(SinkStoreForward.noop());
    sink.flush(events(raw("a")), Map.of());
    try (BoundedLogCapture logs = new BoundedLogCapture(AbstractBufferedFlusher.class)) {
      CompletableFuture<Void> flush = CompletableFuture.runAsync(sink::executeScheduledFlush);
      await(() -> refusedWrites.get() > 3);
      diskFull = false;
      flush.get(10, TimeUnit.SECONDS);

      assertTrue(
          logs.linesContaining("retrying in").stream().allMatch(line -> line.contains(cause)));
      assertFalse(logs.linesContaining("retrying in").isEmpty());
    }
  }

  private BatchS3Flusher flusher(SinkStoreForward store) {
    FileUpload upload = mock(FileUpload.class);
    when(upload.completionFuture())
        .thenReturn(CompletableFuture.completedFuture(mock(CompletedFileUpload.class)));
    when(manager.uploadFile(any(UploadFileRequest.class)))
        .thenAnswer(
            call -> {
              uploaded.add(Files.readString(call.<UploadFileRequest>getArgument(0).source()));
              return upload;
            });
    BatchS3Flusher flusher =
        new BatchS3Flusher(
            new AwsClientFactory.S3TransferResources(
                mock(S3AsyncClient.class), manager, AwsCredentialsSource.processIdentity()),
            "bucket",
            "key",
            new FullDiskWriter(),
            100,
            60_000,
            null,
            JobContext.builder().build(),
            "s3",
            mock(FleakCounter.class),
            mock(FleakCounter.class),
            sinkErrors) {
          @Override
          protected long retryDelayMillis(int attempt) {
            return 1;
          }
        };
    FleakCounter failures = mock(FleakCounter.class);
    doAnswer(call -> writeFailures.incrementAndGet()).when(failures).increase(anyLong(), anyMap());
    flusher.countWriteFailuresOn(failures);
    flusher.enableStoreForward(store, new S3DestinationFailureClassifier());
    flusher.initialize();
    return flusher;
  }

  /** Leaves a partial file behind when the disk is full, as the real writers do. */
  private final class FullDiskWriter implements BlobFileWriter<RecordFleakData> {
    private final BlobFileWriter<RecordFleakData> text =
        EncodingCompiler.fileWriter(
            encoding("[]", "{\"type\":\"text\",\"framing\":{\"type\":\"line\"}}"),
            S3SinkConfigValidator.CAPABILITY);

    @Override
    public List<File> writeToTempFiles(List<RecordFleakData> records, Path dir) throws Exception {
      if (diskFull) {
        partialFiles.add(Files.createTempFile(dir, "partial", ".txt"));
        refusedWrites.incrementAndGet();
        throw refusal;
      }
      return text.writeToTempFiles(records, dir);
    }

    @Override
    public String getFileExtension() {
      return text.getFileExtension();
    }

    @Override
    public void validateRecord(RecordFleakData record) throws Exception {
      text.validateRecord(record);
    }
  }

  private static RecordFleakData raw(String text) {
    return (RecordFleakData) FleakData.wrap(Map.of("__raw__", text));
  }

  private static SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events(
      RecordFleakData... records) {
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    for (RecordFleakData record : records) {
      events.add(record, record);
    }
    return events;
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out");
      Thread.sleep(5);
    }
  }
}
