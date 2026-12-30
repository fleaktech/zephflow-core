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
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.execution.EffectOutcome;
import io.fleak.zephflow.api.execution.ExecutionHooks;
import io.fleak.zephflow.api.execution.ExecutionStoppedException;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.aws.AwsRoleException;
import io.fleak.zephflow.lib.aws.RoleTestSupport;
import io.fleak.zephflow.lib.commands.sink.BlobFileWriter;
import io.fleak.zephflow.lib.commands.sink.BoundedFlushException;
import io.fleak.zephflow.lib.commands.sink.ChronicleStoreForward;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.PassThroughMessagePreProcessor;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.SinkStoreForward;
import io.fleak.zephflow.lib.serdes.encode.EncodingCompiler;
import java.io.File;
import java.io.IOException;
import java.io.Serializable;
import java.nio.channels.ClosedByInterruptException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.*;
import software.amazon.awssdk.transfer.s3.S3TransferManager;
import software.amazon.awssdk.transfer.s3.model.CompletedFileUpload;
import software.amazon.awssdk.transfer.s3.model.FileUpload;
import software.amazon.awssdk.transfer.s3.model.UploadFileRequest;

class BatchS3FlusherTest extends BatchS3FlusherTestSupport {
  @Test
  void boundedUploadHasNoRetryAndAbortDoesNotUploadAgain() throws Exception {
    var manager = mock(software.amazon.awssdk.transfer.s3.S3TransferManager.class);
    var client = mock(software.amazon.awssdk.services.s3.S3AsyncClient.class);
    var upload = mock(software.amazon.awssdk.transfer.s3.model.FileUpload.class);
    var accepted = new java.util.concurrent.atomic.AtomicInteger();
    when(manager.uploadFile(any(software.amazon.awssdk.transfer.s3.model.UploadFileRequest.class)))
        .thenAnswer(
            call -> {
              accepted.incrementAndGet();
              return upload;
            });
    when(upload.completionFuture())
        .thenReturn(
            java.util.concurrent.CompletableFuture.failedFuture(
                new java.io.IOException("accepted but response lost")));
    var hooks =
        new io.fleak.zephflow.api.execution.ExecutionHooks(
            () -> {},
            new io.fleak.zephflow.api.execution.ExecutionHooks.Effects() {
              public long started() {
                return 1;
              }

              public void finished(
                  long id, io.fleak.zephflow.api.execution.EffectOutcome outcome) {}
            },
            Runnable::run);
    var fileWriter =
        EncodingCompiler.fileWriter(
            encoding("[]", "{\"type\":\"json\",\"mode\":\"lines\"}"),
            S3SinkConfigValidator.CAPABILITY);
    var sink =
        new BatchS3Flusher(
            new AwsClientFactory.S3TransferResources(
                client, manager, AwsCredentialsSource.processIdentity()),
            BUCKET_NAME,
            KEY_NAME,
            fileWriter,
            100,
            1,
            null,
            io.fleak.zephflow.api.JobContext.builder().executionHooks(hooks).build(),
            "s3",
            sinkOutputCounter,
            outputSizeCounter,
            sinkErrorCounter);
    sink.initialize();
    var events = new SimpleSinkCommand.PreparedInputEvents<RecordFleakData>();
    var record = (RecordFleakData) FleakData.wrap(Map.of("id", 1));
    events.add(record, record);
    try {
      assertThrows(CompletionException.class, () -> sink.flushBounded(events, Map.of(), hooks));
    } finally {
      sink.abort();
    }
    assertEquals(1, accepted.get());
    verify(manager).close();
    verify(client).close();
  }

  private static final ExecutionHooks BOUNDED_HOOKS =
      new ExecutionHooks(
          () -> {},
          new ExecutionHooks.Effects() {
            public long started() {
              return 1;
            }

            public void finished(long id, EffectOutcome outcome) {}
          },
          Runnable::run);

  private SimpleSinkCommand.FlushResult flushBoundedText(
      S3TransferManager manager, List<RecordFleakData> records) throws Exception {
    BatchS3Flusher sink =
        new BatchS3Flusher(
            new AwsClientFactory.S3TransferResources(
                mock(S3AsyncClient.class), manager, AwsCredentialsSource.processIdentity()),
            BUCKET_NAME,
            KEY_NAME,
            EncodingCompiler.fileWriter(
                encoding("[]", TEXT_LINE), S3SinkConfigValidator.CAPABILITY),
            100,
            60000,
            null,
            JobContext.builder().executionHooks(BOUNDED_HOOKS).build(),
            "s3",
            sinkOutputCounter,
            outputSizeCounter,
            sinkErrorCounter);
    sink.initialize();
    try {
      return sink.flushBounded(events(records), Map.of(), BOUNDED_HOOKS);
    } finally {
      sink.abort();
    }
  }

  private static List<RecordFleakData> nineLinesAndOneBad(RecordFleakData bad) {
    List<RecordFleakData> records =
        new ArrayList<>(asaLines(9).stream().map(BatchS3FlusherTestSupport::raw).toList());
    records.add(bad);
    return records;
  }

  @Test
  void boundedRunReportsABadRecordAsADefiniteFailure() throws Exception {
    S3TransferManager manager = mock(S3TransferManager.class);
    FileUpload upload = mock(FileUpload.class);
    AtomicReference<String> uploaded = new AtomicReference<>();
    when(manager.uploadFile(any(UploadFileRequest.class)))
        .thenAnswer(
            call -> {
              UploadFileRequest request = call.getArgument(0);
              uploaded.set(Files.readString(request.source()));
              return upload;
            });
    when(upload.completionFuture()).thenReturn(CompletableFuture.completedFuture(null));
    RecordFleakData bad = (RecordFleakData) FleakData.wrap(Map.of("message", "no raw"));

    SimpleSinkCommand.FlushResult result = flushBoundedText(manager, nineLinesAndOneBad(bad));

    String content = String.join("\n", asaLines(9)) + "\n";
    assertEquals(
        List.of(
            new SimpleSinkCommand.FlushResult(
                9,
                content.length(),
                List.of(new ErrorOutput(bad, MISSING_RAW)),
                EffectOutcome.counted(9, 9, 1, 0, 1, "s3_record_validation")),
            content),
        List.of(result, uploaded.get()));
  }

  @Test
  void boundedStopDuringUploadKeepsTheRejectedRecordAsADefiniteFailure() throws Exception {
    S3TransferManager manager = mock(S3TransferManager.class);
    ExecutionStoppedException stop = new ExecutionStoppedException("run stopped");
    when(manager.uploadFile(any(UploadFileRequest.class))).thenThrow(stop);
    RecordFleakData bad = (RecordFleakData) FleakData.wrap(Map.of("message", "no raw"));

    BoundedFlushException thrown =
        assertThrows(
            BoundedFlushException.class, () -> flushBoundedText(manager, nineLinesAndOneBad(bad)));

    assertEquals(
        List.of(
            new SimpleSinkCommand.FlushResult(
                0,
                0,
                List.of(new ErrorOutput(bad, MISSING_RAW)),
                EffectOutcome.counted(9, 0, 1, 9, 1, "s3_record_validation")),
            stop),
        List.of(thrown.result(), thrown.getCause()));
  }

  @Test
  void boundedUploadFailureKeepsTheRejectedRecordAsADefiniteFailure() throws Exception {
    S3TransferManager manager = mock(S3TransferManager.class);
    FileUpload upload = mock(FileUpload.class);
    when(manager.uploadFile(any(UploadFileRequest.class))).thenReturn(upload);
    when(upload.completionFuture())
        .thenReturn(CompletableFuture.failedFuture(new IOException("upload down")));
    RecordFleakData bad = (RecordFleakData) FleakData.wrap(Map.of("message", "no raw"));
    List<RecordFleakData> records = nineLinesAndOneBad(bad);

    SimpleSinkCommand.FlushResult result = flushBoundedText(manager, records);

    List<ErrorOutput> errors = new ArrayList<>(List.of(new ErrorOutput(bad, MISSING_RAW)));
    records
        .subList(0, 9)
        .forEach(record -> errors.add(new ErrorOutput(record, "S3 upload failed")));
    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0, 0, errors, EffectOutcome.counted(9, 0, 1, 9, 1, "s3_record_validation")),
        result);
  }

  private BatchS3Flusher unboundedFlusher(
      S3TransferManager manager, BlobFileWriter<RecordFleakData> fileWriter) {
    return unboundedFlusher(manager, fileWriter, false);
  }

  private BatchS3Flusher unboundedFlusher(
      S3TransferManager manager, BlobFileWriter<RecordFleakData> fileWriter, boolean shortRetries) {
    BatchS3Flusher sink =
        new BatchS3Flusher(
            new AwsClientFactory.S3TransferResources(
                mock(S3AsyncClient.class), manager, AwsCredentialsSource.processIdentity()),
            BUCKET_NAME,
            KEY_NAME,
            fileWriter,
            100,
            60000,
            null,
            JobContext.builder().build(),
            "s3",
            sinkOutputCounter,
            outputSizeCounter,
            sinkErrorCounter) {
          @Override
          protected long retryDelayMillis(int attempt) {
            return shortRetries ? 1 : super.retryDelayMillis(attempt);
          }
        };
    sink.enableStoreForward(SinkStoreForward.noop(), new S3DestinationFailureClassifier());
    sink.initialize();
    return sink;
  }

  @Test
  void uploadFailureWithoutAStoreIsRetriedUntilTheUploadSucceeds() throws Exception {
    S3TransferManager manager = mock(S3TransferManager.class);
    FileUpload upload = mock(FileUpload.class);
    when(manager.uploadFile(any(UploadFileRequest.class))).thenReturn(upload);
    AtomicInteger failing = new AtomicInteger(5);
    when(upload.completionFuture())
        .thenAnswer(
            invocation ->
                failing.getAndDecrement() > 0
                    ? CompletableFuture.failedFuture(new IOException("upload down"))
                    : CompletableFuture.completedFuture(null));
    BatchS3Flusher sink =
        new BatchS3Flusher(
            new AwsClientFactory.S3TransferResources(
                mock(S3AsyncClient.class), manager, AwsCredentialsSource.processIdentity()),
            BUCKET_NAME,
            KEY_NAME,
            EncodingCompiler.fileWriter(
                encoding("[]", TEXT_LINE), S3SinkConfigValidator.CAPABILITY),
            2,
            60000,
            null,
            JobContext.builder().build(),
            "s3",
            sinkOutputCounter,
            outputSizeCounter,
            sinkErrorCounter) {
          @Override
          protected long retryDelayMillis(int attempt) {
            return 1;
          }
        };
    sink.enableStoreForward(SinkStoreForward.noop(), new S3DestinationFailureClassifier());
    sink.initialize();

    try {
      SimpleSinkCommand.FlushResult result =
          sink.flush(events(List.of(raw("line 1"), raw("line 2"))), Map.of());

      assertEquals(2, result.successCount());
      assertTrue(result.errorOutputList().isEmpty());
      verify(manager, times(6)).uploadFile(any(UploadFileRequest.class));
    } finally {
      sink.abort();
    }
  }

  @Test
  void aFailedUploadAttemptCountsOneWriteFailure() throws Exception {
    S3TransferManager manager = mock(S3TransferManager.class);
    FileUpload upload = mock(FileUpload.class);
    when(manager.uploadFile(any(UploadFileRequest.class))).thenReturn(upload);
    AtomicInteger failing = new AtomicInteger(1);
    when(upload.completionFuture())
        .thenAnswer(
            invocation ->
                failing.getAndDecrement() > 0
                    ? CompletableFuture.failedFuture(new IOException("upload down"))
                    : CompletableFuture.completedFuture(null));
    BatchS3Flusher sink =
        new BatchS3Flusher(
            new AwsClientFactory.S3TransferResources(
                mock(S3AsyncClient.class), manager, AwsCredentialsSource.processIdentity()),
            BUCKET_NAME,
            KEY_NAME,
            EncodingCompiler.fileWriter(
                encoding("[]", TEXT_LINE), S3SinkConfigValidator.CAPABILITY),
            2,
            60000,
            null,
            JobContext.builder().build(),
            "s3",
            sinkOutputCounter,
            outputSizeCounter,
            sinkErrorCounter) {
          @Override
          protected long retryDelayMillis(int attempt) {
            return 1;
          }
        };
    FleakCounter writeFailures = mock(FleakCounter.class);
    sink.countWriteFailuresOn(writeFailures);
    sink.initialize();

    try {
      SimpleSinkCommand.FlushResult result =
          sink.flush(events(List.of(raw("line 1"), raw("line 2"))), Map.of());

      assertEquals(2, result.successCount());
      verify(writeFailures, times(1)).increase(1, Map.of());
    } finally {
      sink.abort();
    }
  }

  @Test
  void uploadFailureWithARejectedRecordThrowsADestinationFailureCarryingIt() throws Exception {
    S3TransferManager manager = mock(S3TransferManager.class);
    FileUpload upload = mock(FileUpload.class);
    when(manager.uploadFile(any(UploadFileRequest.class))).thenReturn(upload);
    IOException uploadDown = new IOException("upload down");
    when(upload.completionFuture()).thenReturn(CompletableFuture.failedFuture(uploadDown));
    RecordFleakData bad = (RecordFleakData) FleakData.wrap(Map.of("message", "no raw"));
    BatchS3Flusher sink =
        unboundedFlusher(
            manager,
            EncodingCompiler.fileWriter(
                encoding("[]", TEXT_LINE), S3SinkConfigValidator.CAPABILITY),
            true);

    try {
      DestinationFailureException thrown =
          assertThrows(
              DestinationFailureException.class,
              () -> sink.flushNow(events(nineLinesAndOneBad(bad)), Map.of()));
      assertEquals(
          List.of(List.of(new ErrorOutput(bad, MISSING_RAW)), uploadDown),
          List.of(thrown.getRecordErrors(), thrown.getCause().getCause()));
    } finally {
      sink.abort();
    }
  }

  @SuppressWarnings("unchecked")
  @Test
  void flushNowRethrowsATempFileFailureSoReplayKeepsTheRecords() throws Exception {
    BlobFileWriter<RecordFleakData> fileWriter = mock(BlobFileWriter.class);
    when(fileWriter.writeToTempFiles(anyList(), any()))
        .thenThrow(new IOException("No space left on device"));
    S3TransferManager manager = mock(S3TransferManager.class);
    RecordFleakData record = (RecordFleakData) FleakData.wrap(Map.of("id", 1));
    BatchS3Flusher sink = unboundedFlusher(manager, fileWriter);

    try {
      BatchS3Flusher.TempFileWriteException thrown =
          assertThrows(
              BatchS3Flusher.TempFileWriteException.class,
              () -> sink.flushNow(events(List.of(record)), Map.of()));
      assertEquals(
          List.of(
              "S3 sink could not write the batch to a temporary file", "No space left on device"),
          List.of(thrown.getMessage(), thrown.getCause().getMessage()));
      verify(manager, never()).uploadFile(any(UploadFileRequest.class));
    } finally {
      sink.abort();
    }
  }

  @Test
  void stoppingReplayDuringATextTempFileWriteKeepsTheChunkOnDisk(@TempDir Path storeDir)
      throws Exception {
    BlobFileWriter<RecordFleakData> text = textWriter();
    CountDownLatch writing = new CountDownLatch(1);
    BlobFileWriter<RecordFleakData> fileWriter =
        new DelegatingBlobFileWriter(text) {
          @Override
          public List<File> writeToTempFiles(List<RecordFleakData> records, Path dir)
              throws Exception {
            writing.countDown();
            try {
              new CountDownLatch(1).await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new ClosedByInterruptException();
            }
            return text.writeToTempFiles(records, dir);
          }
        };
    S3TransferManager manager = mock(S3TransferManager.class);
    BatchS3Flusher sink = unboundedFlusher(manager, fileWriter);
    ChronicleStoreForward store = replayStore(storeDir, sink);
    List<RecordFleakData> records = List.of(raw("line a"), raw("line b"));

    try {
      store.offer(records);
      assertTrue(writing.await(10, TimeUnit.SECONDS));
      store.stopReplay();
      store.close();

      assertEquals(records, replayedByANewStore(storeDir));
      verify(manager, never()).uploadFile(any(UploadFileRequest.class));
    } finally {
      store.close();
      sink.abort();
    }
  }

  @Test
  void stoppingReplayDuringAHangingUploadReturnsAndKeepsTheChunkOnDisk(@TempDir Path storeDir)
      throws Exception {
    S3TransferManager manager = mock(S3TransferManager.class);
    FileUpload upload = mock(FileUpload.class);
    CompletableFuture<CompletedFileUpload> hanging = new CompletableFuture<>();
    when(manager.uploadFile(any(UploadFileRequest.class))).thenReturn(upload);
    when(upload.completionFuture()).thenReturn(hanging);
    BatchS3Flusher sink = unboundedFlusher(manager, textWriter());
    ChronicleStoreForward store = replayStore(storeDir, sink);
    List<RecordFleakData> records = List.of(raw("line a"), raw("line b"));

    try {
      store.offer(records);
      verify(manager, timeout(10_000)).uploadFile(any(UploadFileRequest.class));
      CompletableFuture.runAsync(store::stopReplay).get(10, TimeUnit.SECONDS);
      store.close();

      assertEquals(records, replayedByANewStore(storeDir));
    } finally {
      hanging.cancel(true);
      store.close();
      sink.abort();
    }
  }

  @Test
  void replayRetriesAChunkAfterATempFileFailure(@TempDir Path storeDir) throws Exception {
    BlobFileWriter<RecordFleakData> text = textWriter();
    AtomicInteger writes = new AtomicInteger();
    BlobFileWriter<RecordFleakData> fileWriter =
        new DelegatingBlobFileWriter(text) {
          @Override
          public List<File> writeToTempFiles(List<RecordFleakData> records, Path dir)
              throws Exception {
            if (writes.incrementAndGet() == 1) {
              throw new IOException("No space left on device");
            }
            return text.writeToTempFiles(records, dir);
          }
        };
    S3TransferManager manager = mock(S3TransferManager.class);
    FileUpload upload = mock(FileUpload.class);
    when(manager.uploadFile(any(UploadFileRequest.class))).thenReturn(upload);
    when(upload.completionFuture())
        .thenReturn(CompletableFuture.completedFuture(mock(CompletedFileUpload.class)));
    BatchS3Flusher sink = unboundedFlusher(manager, fileWriter);
    FleakCounter dropped = mock(FleakCounter.class);
    ChronicleStoreForward store =
        new ChronicleStoreForward(
            new ChronicleStoreForward.Config(storeDir, 1 << 20, 50, 100, "s3"),
            sink::keepsForReplay,
            null,
            null,
            dropped);
    sink.enableStoreForward(store, new S3DestinationFailureClassifier());
    store.start(replayTarget(sink));

    try {
      store.offer(List.of(raw("line a"), raw("line b")));
      verify(manager, timeout(10_000)).uploadFile(any(UploadFileRequest.class));
      await(() -> !store.isBuffering());

      assertEquals(2, writes.get());
      verify(dropped, never()).increase(anyLong(), anyMap());
    } finally {
      store.close();
      sink.abort();
    }
  }

  private static BlobFileWriter<RecordFleakData> textWriter() {
    return EncodingCompiler.fileWriter(encoding("[]", TEXT_LINE), S3SinkConfigValidator.CAPABILITY);
  }

  private ChronicleStoreForward replayStore(Path storeDir, BatchS3Flusher sink) {
    ChronicleStoreForward store =
        new ChronicleStoreForward(
            new ChronicleStoreForward.Config(storeDir, 1 << 20, 50, 100, "s3"),
            new S3DestinationFailureClassifier()::isDestinationFailure,
            null,
            null,
            null);
    sink.enableStoreForward(store, new S3DestinationFailureClassifier());
    store.start(replayTarget(sink));
    return store;
  }

  private SinkStoreForward.ReplayTarget replayTarget(BatchS3Flusher sink) {
    return sink.replayTarget(
        new PassThroughMessagePreProcessor(),
        sinkOutputCounter,
        outputSizeCounter,
        sinkErrorCounter,
        mock(FleakCounter.class));
  }

  private static List<RecordFleakData> replayedByANewStore(Path storeDir) throws Exception {
    List<RecordFleakData> delivered = new CopyOnWriteArrayList<>();
    ChronicleStoreForward reopened =
        new ChronicleStoreForward(
            new ChronicleStoreForward.Config(storeDir, 1 << 20, 50, 100, "s3"),
            t -> true,
            null,
            null,
            null);
    try {
      reopened.start(delivered::addAll);
      await(() -> !reopened.isBuffering());
      return delivered;
    } finally {
      reopened.close();
    }
  }

  private static class DelegatingBlobFileWriter implements BlobFileWriter<RecordFleakData> {
    private final BlobFileWriter<RecordFleakData> delegate;

    DelegatingBlobFileWriter(BlobFileWriter<RecordFleakData> delegate) {
      this.delegate = delegate;
    }

    @Override
    public List<File> writeToTempFiles(List<RecordFleakData> records, Path dir) throws Exception {
      return delegate.writeToTempFiles(records, dir);
    }

    @Override
    public String getFileExtension() {
      return delegate.getFileExtension();
    }

    @Override
    public void validateRecord(RecordFleakData record) throws Exception {
      delegate.validateRecord(record);
    }
  }

  @SuppressWarnings("unchecked")
  @Test
  void tempFileFailureOnATimerFlushIsCountedAndNotStored(@TempDir Path storeDir) throws Exception {
    BlobFileWriter<RecordFleakData> fileWriter = mock(BlobFileWriter.class);
    when(fileWriter.writeToTempFiles(anyList(), any()))
        .thenThrow(new IOException("No space left on device"));
    FleakCounter bufferedCounter = mock(FleakCounter.class);
    ChronicleStoreForward store =
        new ChronicleStoreForward(
            new ChronicleStoreForward.Config(storeDir, 1 << 20, 100, 100, "s3"),
            new S3DestinationFailureClassifier()::isDestinationFailure,
            bufferedCounter,
            mock(FleakCounter.class),
            mock(FleakCounter.class));
    BatchS3Flusher sink =
        new BatchS3Flusher(
            new AwsClientFactory.S3TransferResources(
                mock(S3AsyncClient.class),
                mock(S3TransferManager.class),
                AwsCredentialsSource.processIdentity()),
            BUCKET_NAME,
            KEY_NAME,
            fileWriter,
            100,
            60000,
            null,
            JobContext.builder().build(),
            "s3",
            sinkOutputCounter,
            outputSizeCounter,
            sinkErrorCounter);
    sink.enableStoreForward(store, new S3DestinationFailureClassifier());
    sink.initialize();
    store.start(records -> {});
    RecordFleakData record = (RecordFleakData) FleakData.wrap(Map.of("id", 1));

    try {
      sink.flush(events(List.of(record)), Map.of());
      sink.executeScheduledFlush();
      assertFalse(store.isBuffering());
      verify(sinkErrorCounter).increase(1L, Map.of());
      verify(bufferedCounter, never()).increase(anyLong(), anyMap());
    } finally {
      sink.abort();
      store.close();
    }
  }

  private static S3Exception noSuchBucket() {
    String detail =
        "The specified bucket does not exist: collector-bucket at"
            + " collector-bucket.s3.collector.internal.example/logs/2026/12/09/object.json";
    return (S3Exception)
        S3Exception.builder()
            .message(detail)
            .statusCode(404)
            .awsErrorDetails(
                AwsErrorDetails.builder().errorCode("NoSuchBucket").errorMessage(detail).build())
            .build();
  }

  @Test
  void boundedUploadFailureNamesTheS3ErrorCodeInsteadOfTheS3Message() throws Exception {
    S3TransferManager manager = mock(S3TransferManager.class);
    FileUpload upload = mock(FileUpload.class);
    when(manager.uploadFile(any(UploadFileRequest.class))).thenReturn(upload);
    when(upload.completionFuture()).thenReturn(CompletableFuture.failedFuture(noSuchBucket()));
    RecordFleakData bad = (RecordFleakData) FleakData.wrap(Map.of("message", "no raw"));
    List<RecordFleakData> records = nineLinesAndOneBad(bad);

    SimpleSinkCommand.FlushResult result = flushBoundedText(manager, records);

    List<ErrorOutput> errors = new ArrayList<>(List.of(new ErrorOutput(bad, MISSING_RAW)));
    records
        .subList(0, 9)
        .forEach(
            record ->
                errors.add(new ErrorOutput(record, "S3 upload failed (NoSuchBucket, HTTP 404)")));
    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0, 0, errors, EffectOutcome.counted(9, 0, 1, 9, 1, "s3_record_validation")),
        result);
  }

  @Test
  void uploadFailureOfARoleAwsNoLongerLetsBeAssumedNamesTheRole() throws Exception {
    String roleArn = "arn:aws:iam::123456789012:role/writer";
    AwsRoleException refused = RoleTestSupport.refusedByAws(roleArn);
    S3TransferManager manager = mock(S3TransferManager.class);
    FileUpload upload = mock(FileUpload.class);
    when(manager.uploadFile(any(UploadFileRequest.class))).thenReturn(upload);
    when(upload.completionFuture()).thenReturn(CompletableFuture.failedFuture(refused));
    RecordFleakData bad = (RecordFleakData) FleakData.wrap(Map.of("message", "no raw"));
    List<RecordFleakData> records = nineLinesAndOneBad(bad);

    SimpleSinkCommand.FlushResult result = flushBoundedText(manager, records);

    List<ErrorOutput> errors = new ArrayList<>(List.of(new ErrorOutput(bad, MISSING_RAW)));
    records
        .subList(0, 9)
        .forEach(
            record ->
                errors.add(new ErrorOutput(record, RoleTestSupport.notAssumedMessage(roleArn))));
    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0, 0, errors, EffectOutcome.counted(9, 0, 1, 9, 1, "s3_record_validation")),
        result);
  }

  @Test
  void uploadFailureWithARejectedRecordNamesTheS3ErrorCodeInsteadOfTheS3Message() throws Exception {
    S3TransferManager manager = mock(S3TransferManager.class);
    FileUpload upload = mock(FileUpload.class);
    when(manager.uploadFile(any(UploadFileRequest.class))).thenReturn(upload);
    when(upload.completionFuture()).thenReturn(CompletableFuture.failedFuture(noSuchBucket()));
    RecordFleakData bad = (RecordFleakData) FleakData.wrap(Map.of("message", "no raw"));
    BatchS3Flusher sink =
        unboundedFlusher(
            manager,
            EncodingCompiler.fileWriter(
                encoding("[]", TEXT_LINE), S3SinkConfigValidator.CAPABILITY),
            true);

    try {
      DestinationFailureException thrown =
          assertThrows(
              DestinationFailureException.class,
              () -> sink.flushNow(events(nineLinesAndOneBad(bad)), Map.of()));
      assertEquals("S3 upload failed (NoSuchBucket, HTTP 404)", thrown.getMessage());
    } finally {
      sink.abort();
    }
  }

  private BatchS3Flusher testRunFlusher(
      S3TransferManager manager, BlobFileWriter<RecordFleakData> fileWriter) {
    Map<String, Serializable> properties = new HashMap<>();
    properties.put(JobContext.FLAG_TEST_MODE, true);
    BatchS3Flusher sink =
        new BatchS3Flusher(
            new AwsClientFactory.S3TransferResources(
                mock(S3AsyncClient.class), manager, AwsCredentialsSource.processIdentity()),
            BUCKET_NAME,
            KEY_NAME,
            fileWriter,
            2,
            60000,
            null,
            JobContext.builder().otherProperties(properties).build(),
            "s3",
            sinkOutputCounter,
            outputSizeCounter,
            sinkErrorCounter) {
          @Override
          protected long retryDelayMillis(int attempt) {
            return 1;
          }
        };
    sink.initialize();
    return sink;
  }

  @Test
  void anUploadFailureWithoutARejectedRecordNamesTheS3ErrorCodeInsteadOfTheS3Message()
      throws Exception {
    S3TransferManager manager = mock(S3TransferManager.class);
    FileUpload upload = mock(FileUpload.class);
    when(manager.uploadFile(any(UploadFileRequest.class))).thenReturn(upload);
    when(upload.completionFuture()).thenReturn(CompletableFuture.failedFuture(noSuchBucket()));
    List<RecordFleakData> records = List.of(raw("line 1"), raw("line 2"));
    BatchS3Flusher sink =
        testRunFlusher(
            manager,
            EncodingCompiler.fileWriter(
                encoding("[]", TEXT_LINE), S3SinkConfigValidator.CAPABILITY));

    try {
      String failed = "S3 upload failed (NoSuchBucket, HTTP 404)";
      assertEquals(
          new SimpleSinkCommand.FlushResult(
              0,
              0,
              List.of(
                  ErrorOutput.undelivered(records.get(0), failed),
                  ErrorOutput.undelivered(records.get(1), failed))),
          sink.flush(events(records), Map.of()));
    } finally {
      sink.abort();
    }
  }

  @Test
  void aTemporaryFileThatCannotBeWrittenNamesNoLocalPath() throws Exception {
    @SuppressWarnings("unchecked")
    BlobFileWriter<RecordFleakData> fileWriter = mock(BlobFileWriter.class);
    when(fileWriter.writeToTempFiles(anyList(), any()))
        .thenThrow(new IOException("No space left on device: /var/zephflow/tmp/s3-batch-17.txt"));
    List<RecordFleakData> records = List.of(raw("line 1"), raw("line 2"));
    BatchS3Flusher sink = testRunFlusher(mock(S3TransferManager.class), fileWriter);

    try {
      String failed = "S3 sink could not write the batch to a temporary file";
      assertEquals(
          new SimpleSinkCommand.FlushResult(
              0,
              0,
              List.of(
                  ErrorOutput.undelivered(records.get(0), failed),
                  ErrorOutput.undelivered(records.get(1), failed))),
          sink.flush(events(records), Map.of()));
    } finally {
      sink.abort();
    }
  }
}
