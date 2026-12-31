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

import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.execution.EffectOutcome;
import io.fleak.zephflow.api.execution.ExecutionStoppedException;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.aws.AwsErrors;
import io.fleak.zephflow.lib.commands.FleakErrorText;
import io.fleak.zephflow.lib.commands.sink.AbstractBufferedFlusher;
import io.fleak.zephflow.lib.commands.sink.BatchTempFiles;
import io.fleak.zephflow.lib.commands.sink.BlobFileWriter;
import io.fleak.zephflow.lib.commands.sink.BoundedFlushException;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.TempFileWriteException;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.transfer.s3.model.FileUpload;
import software.amazon.awssdk.transfer.s3.model.UploadFileRequest;

/**
 * Buffered S3 flusher that writes records to temp files using S3FileWriter strategy, then uploads
 * to S3. Supports multiple file formats (text-based and Parquet) through the S3FileWriter
 * interface.
 *
 * <p>Path pattern: {keyName}/year={yyyy}/month={mm}/day={dd}/{uuid}.{ext}
 */
@Slf4j
public class BatchS3Flusher extends AbstractBufferedFlusher<RecordFleakData> {
  private static final String UPLOAD_FAILED = "S3 upload failed";
  private static final String TEMP_FILE_FAILED =
      "S3 sink could not write the batch to a temporary file";

  private final AwsClientFactory.S3TransferResources s3TransferResources;
  private final String bucketName;
  private final String keyName;
  private final BlobFileWriter<RecordFleakData> fileWriter;
  private final int batchSize;
  private final long flushIntervalMs;
  private Path tempDirectory;

  /** The records a batch will upload, the ones it cannot, and the temp files, null without any. */
  private record Prepared(
      List<Pair<RecordFleakData, RecordFleakData>> valid,
      List<ErrorOutput> rejected,
      BatchTempFiles tempFiles) {}

  public BatchS3Flusher(
      AwsClientFactory.S3TransferResources s3TransferResources,
      String bucketName,
      String keyName,
      BlobFileWriter<RecordFleakData> fileWriter,
      int batchSize,
      long flushIntervalMs,
      DlqWriter dlqWriter,
      JobContext jobContext,
      String nodeId,
      FleakCounter sinkOutputCounter,
      FleakCounter outputSizeCounter,
      FleakCounter sinkErrorCounter) {
    super(dlqWriter, jobContext, nodeId, sinkOutputCounter, outputSizeCounter, sinkErrorCounter);
    this.s3TransferResources = s3TransferResources;
    this.bucketName = bucketName;
    this.keyName = keyName;
    this.fileWriter = fileWriter;
    this.batchSize = batchSize;
    this.flushIntervalMs = flushIntervalMs;
  }

  @Override
  public void initialize() {
    try {
      tempDirectory = Files.createTempDirectory("s3-batch-flusher");
      tempDirectory.toFile().deleteOnExit();
      log.info("Created temp directory for S3 batch flusher: {}", tempDirectory);
    } catch (IOException e) {
      throw new RuntimeException("Failed to create temp directory for S3 batch flusher", e);
    }
    super.initialize();
  }

  @Override
  protected int getBatchSize() {
    return batchSize;
  }

  @Override
  protected long getFlushIntervalMs() {
    return flushIntervalMs;
  }

  @Override
  protected String getSchedulerThreadName() {
    return "s3-batch-flusher-timer";
  }

  @Override
  protected SimpleSinkCommand.FlushResult doFlush(
      List<Pair<RecordFleakData, RecordFleakData>> batch) throws Exception {
    return doFlushWithRetry(batch);
  }

  @Override
  protected SimpleSinkCommand.FlushResult doFlushWithRetry(
      List<Pair<RecordFleakData, RecordFleakData>> batch) throws Exception {
    Prepared prepared = writeTempFilesWithRetry(() -> prepare(batch));
    List<Pair<RecordFleakData, RecordFleakData>> valid = prepared.valid();
    List<ErrorOutput> rejected = prepared.rejected();
    if (valid.isEmpty()) {
      return withRejected(
          new SimpleSinkCommand.FlushResult(0, 0, List.of()), rejected, batch.size());
    }
    String baseKey = generateS3KeyBase();

    try {
      return withRejected(
          uploadWithRetry(prepared.tempFiles().files(), baseKey, valid.size()),
          rejected,
          batch.size());
    } catch (ExecutionStoppedException stopped) {
      if (boundedHooks == null || rejected.isEmpty()) {
        throw stopped;
      }
      throw new BoundedFlushException(unsent(valid.size(), rejected), stopped);
    } catch (RuntimeException failure) {
      if (rejected.isEmpty()) {
        throw failure;
      }
      String message = AwsErrors.describe(UPLOAD_FAILED, failure);
      if (boundedHooks == null) {
        throw new DestinationFailureException(message, failure, rejected);
      }
      List<ErrorOutput> errors = new ArrayList<>(rejected);
      valid.forEach(pair -> errors.add(new ErrorOutput(pair.getLeft(), message)));
      return unsent(valid.size(), errors, rejected.size());
    } finally {
      prepared.tempFiles().close();
    }
  }

  /**
   * Encodes the batch. When that fails because some records cannot be written, those are rejected
   * and the rest are encoded on their own.
   */
  private Prepared prepare(List<Pair<RecordFleakData, RecordFleakData>> batch) throws Exception {
    List<ErrorOutput> rejected = new ArrayList<>();
    try {
      return new Prepared(batch, rejected, writeTempFiles(batch));
    } catch (Exception e) {
      List<Pair<RecordFleakData, RecordFleakData>> valid = validRecords(batch, rejected);
      if (rejected.isEmpty()) {
        throw e;
      }
      return new Prepared(valid, rejected, valid.isEmpty() ? null : writeTempFiles(valid));
    }
  }

  @Override
  public String describeFailure(Throwable failure) {
    return FleakErrorText.of(failure).orElseGet(() -> AwsErrors.describe(UPLOAD_FAILED, failure));
  }

  @Override
  protected boolean retryOnReplay(Throwable failure) {
    return failure instanceof TempFileWriteException;
  }

  private BatchTempFiles writeTempFiles(List<Pair<RecordFleakData, RecordFleakData>> pairs)
      throws Exception {
    try {
      return BatchTempFiles.write(fileWriter, rights(pairs), tempDirectory);
    } catch (Exception e) {
      throw boundedHooks == null ? new TempFileWriteException(TEMP_FILE_FAILED, e) : e;
    }
  }

  private static List<RecordFleakData> rights(List<Pair<RecordFleakData, RecordFleakData>> pairs) {
    return pairs.stream().map(Pair::getRight).toList();
  }

  private static SimpleSinkCommand.FlushResult unsent(int validCount, List<ErrorOutput> rejected) {
    return unsent(validCount, rejected, rejected.size());
  }

  private static SimpleSinkCommand.FlushResult unsent(
      int validCount, List<ErrorOutput> errors, int rejectedCount) {
    return new SimpleSinkCommand.FlushResult(
        0,
        0,
        errors,
        EffectOutcome.counted(
            validCount, 0, rejectedCount, validCount, rejectedCount, "s3_record_validation"));
  }

  private List<Pair<RecordFleakData, RecordFleakData>> validRecords(
      List<Pair<RecordFleakData, RecordFleakData>> batch, List<ErrorOutput> rejected) {
    List<Pair<RecordFleakData, RecordFleakData>> valid = new ArrayList<>();
    for (Pair<RecordFleakData, RecordFleakData> pair : batch) {
      try {
        fileWriter.validateRecord(pair.getRight());
        valid.add(pair);
      } catch (Exception e) {
        rejected.add(
            new ErrorOutput(pair.getLeft(), "Record validation failed: " + e.getMessage()));
      }
    }
    return valid;
  }

  private SimpleSinkCommand.FlushResult withRejected(
      SimpleSinkCommand.FlushResult uploaded, List<ErrorOutput> rejected, int attempted) {
    if (rejected.isEmpty()) {
      return uploaded;
    }
    EffectOutcome outcome =
        boundedHooks == null
            ? null
            : EffectOutcome.counted(
                attempted - rejected.size(),
                uploaded.successCount(),
                rejected.size(),
                0,
                rejected.size(),
                "s3_record_validation");
    return new SimpleSinkCommand.FlushResult(
        uploaded.successCount(), uploaded.flushedDataSize(), rejected, outcome);
  }

  private SimpleSinkCommand.FlushResult uploadWithRetry(
      List<File> tempFiles, String baseKey, int recordCount) {
    int attempt = 0;
    while (true) {
      attempt++;
      try {
        long totalSize = 0;
        for (int i = 0; i < tempFiles.size(); i++) {
          if (boundedHooks != null) boundedHooks.control().checkpoint();
          File tempFile = tempFiles.get(i);
          String s3Key =
              tempFiles.size() == 1
                  ? baseKey + "." + fileWriter.getFileExtension()
                  : String.format("%s_part%d.%s", baseKey, i, fileWriter.getFileExtension());
          uploadToS3(tempFile, s3Key);
          totalSize += tempFile.length();
        }
        log.info(
            "Uploaded {} records to {} file(s) in s3://{}/...",
            recordCount,
            tempFiles.size(),
            bucketName);
        return new SimpleSinkCommand.FlushResult(recordCount, totalSize, List.of());
      } catch (RuntimeException e) {
        countFailedAttempt(e);
        if (boundedHooks != null || !shouldRetry(attempt, e)) {
          throw e;
        }
        awaitRetry(attempt, e);
      }
    }
  }

  @Override
  protected void ensureCanWriteRecord(RecordFleakData record) throws Exception {
    fileWriter.validateRecord(record);
  }

  private String generateS3KeyBase() {
    ZonedDateTime utc = ZonedDateTime.now(ZoneOffset.UTC);
    return String.format(
        "%s/year=%04d/month=%02d/day=%02d/%s",
        keyName, utc.getYear(), utc.getMonthValue(), utc.getDayOfMonth(), UUID.randomUUID());
  }

  private void uploadToS3(File file, String s3Key) {
    UploadFileRequest uploadRequest =
        UploadFileRequest.builder()
            .putObjectRequest(b -> b.bucket(bucketName).key(s3Key))
            .source(file.toPath())
            .build();

    FileUpload upload = s3TransferResources.transferManager().uploadFile(uploadRequest);
    try {
      upload.completionFuture().get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      upload.completionFuture().cancel(true);
      throw new CompletionException("S3 upload interrupted", e);
    } catch (ExecutionException e) {
      throw new CompletionException(e.getCause());
    }
  }

  public void close() {
    stopFlushTimer();
    List<Pair<RecordFleakData, RecordFleakData>> remaining = swapBufferIfNotEmpty();
    if (!remaining.isEmpty()) {
      log.info("Flushing {} remaining records on close", remaining.size());
      handleOutOfBandFlushErrors(executeFlushOutOfBand(remaining, Map.of()));
    }
    s3TransferResources.close();
    if (dlqWriter != null) {
      try {
        dlqWriter.close();
      } catch (Exception e) {
        if (boundedHooks != null) log.warn("Bounded S3 DLQ cleanup failed");
        else log.warn("Failed to close DLQ writer", e);
      }
    }
    cleanupTempDirectory();
  }

  private void cleanupTempDirectory() {
    if (tempDirectory != null) {
      try {
        FileUtils.deleteDirectory(tempDirectory.toFile());
        log.debug("Cleaned up temp directory: {}", tempDirectory);
      } catch (IOException e) {
        if (boundedHooks != null) log.warn("Bounded S3 temporary directory cleanup failed");
        else log.warn("Failed to cleanup temp directory: {}", tempDirectory, e);
      }
    }
  }
}
