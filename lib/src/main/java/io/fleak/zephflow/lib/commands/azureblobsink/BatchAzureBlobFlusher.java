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

import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.models.BlobErrorCode;
import com.azure.storage.blob.models.BlobStorageException;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.execution.EffectOutcome;
import io.fleak.zephflow.api.execution.ExecutionStoppedException;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.FleakErrorText;
import io.fleak.zephflow.lib.commands.sink.AbstractBufferedFlusher;
import io.fleak.zephflow.lib.commands.sink.BatchTempFiles;
import io.fleak.zephflow.lib.commands.sink.BlobFileWriter;
import io.fleak.zephflow.lib.commands.sink.BoundedFlushException;
import io.fleak.zephflow.lib.commands.sink.DestinationErrors;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureClassifier;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.TempFileWriteException;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.lang3.tuple.Pair;

/**
 * Buffers records and writes each batch as one file (or several parts) in an Azure Blob container,
 * encoded by the configured {@link BlobFileWriter} — the Azure counterpart of the S3 batch flusher,
 * with the same date-partitioned layout: {@code prefix/year=YYYY/month=MM/day=DD/<uuid>.<ext>}.
 */
@Slf4j
public class BatchAzureBlobFlusher extends AbstractBufferedFlusher<RecordFleakData> {

  private static final String VALIDATION_REASON = "azure_blob_record_validation";
  private static final String UPLOAD_FAILED = "Azure Blob upload failed";
  private static final String TEMP_FILE_FAILED =
      "Azure Blob sink could not write the batch to a temporary file";

  private final BlobContainerClient containerClient;
  private final String blobNamePrefix;
  private final BlobFileWriter<RecordFleakData> fileWriter;
  private final int batchSize;
  private final long flushIntervalMs;
  private Path tempDirectory;

  /**
   * Where and how a flusher writes: the container, the blob name prefix (empty for the container
   * root), the file encoding, and when a batch is flushed.
   */
  public record Target(
      BlobContainerClient containerClient,
      String blobNamePrefix,
      BlobFileWriter<RecordFleakData> fileWriter,
      int batchSize,
      long flushIntervalMs) {}

  /** The records a batch will upload, and the temp files they were encoded into. */
  private record Prepared(
      List<Pair<RecordFleakData, RecordFleakData>> valid,
      List<ErrorOutput> rejected,
      BatchTempFiles tempFiles) {}

  public BatchAzureBlobFlusher(
      Target target,
      DlqWriter dlqWriter,
      JobContext jobContext,
      String nodeId,
      FleakCounter sinkOutputCounter,
      FleakCounter outputSizeCounter,
      FleakCounter sinkErrorCounter) {
    super(dlqWriter, jobContext, nodeId, sinkOutputCounter, outputSizeCounter, sinkErrorCounter);
    this.containerClient = target.containerClient();
    this.blobNamePrefix = target.blobNamePrefix();
    this.fileWriter = target.fileWriter();
    this.batchSize = target.batchSize();
    this.flushIntervalMs = target.flushIntervalMs();
  }

  @Override
  public void initialize() {
    try {
      tempDirectory = Files.createTempDirectory("azure-blob-batch-flusher");
      tempDirectory.toFile().deleteOnExit();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to create temp directory for Azure Blob flusher", e);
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
    return "azure-blob-batch-flusher-timer";
  }

  /** The service never looks into a blob, so only the encoding can refuse a record. */
  @Override
  protected DestinationFailureClassifier replayFailureClassifier() {
    return failure -> !(failure instanceof TempFileWriteException);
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
    List<ErrorOutput> rejected = prepared.rejected();
    if (prepared.valid().isEmpty()) {
      return withRejected(
          new SimpleSinkCommand.FlushResult(0, 0, List.of()), rejected, batch.size());
    }
    try {
      return upload(prepared, rejected, batch.size());
    } finally {
      prepared.tempFiles().close();
    }
  }

  /**
   * Encodes the batch. When encoding fails because some records cannot be written, those records
   * are rejected and the rest are encoded on their own.
   */
  private Prepared prepare(List<Pair<RecordFleakData, RecordFleakData>> batch) throws Exception {
    List<ErrorOutput> rejected = new ArrayList<>();
    try {
      return new Prepared(batch, rejected, writeTempFiles(batch));
    } catch (Exception e) {
      List<Pair<RecordFleakData, RecordFleakData>> valid = validRecords(batch, rejected);
      Exception unwritable = e;
      if (!rejected.isEmpty()) {
        try {
          return new Prepared(valid, rejected, valid.isEmpty() ? null : writeTempFiles(valid));
        } catch (TempFileWriteException stillUnwritable) {
          unwritable = stillUnwritable;
        }
      }
      if (!isReplaying() || TempFileWriteException.storageFailure(unwritable).isPresent()) {
        throw unwritable;
      }
      List<Pair<RecordFleakData, RecordFleakData>> writable = writableRecords(valid, rejected);
      if (writable.size() == valid.size()) {
        throw unwritable;
      }
      return new Prepared(writable, rejected, writable.isEmpty() ? null : writeTempFiles(writable));
    }
  }

  private SimpleSinkCommand.FlushResult upload(
      Prepared prepared, List<ErrorOutput> rejected, int attempted) {
    int validCount = prepared.valid().size();
    try {
      return withRejected(
          uploadWithRetry(prepared.tempFiles().files(), generateBlobNameBase(), validCount),
          rejected,
          attempted);
    } catch (ExecutionStoppedException stopped) {
      if (boundedHooks == null || rejected.isEmpty()) {
        throw stopped;
      }
      throw new BoundedFlushException(unsent(validCount, rejected), stopped);
    } catch (RuntimeException failure) {
      if (rejected.isEmpty() && !isReplaying()) {
        throw failure;
      }
      String message = uploadFailed(failure);
      if (boundedHooks == null) {
        throw new DestinationFailureException(message, failure, rejected);
      }
      List<ErrorOutput> errors = new ArrayList<>(rejected);
      prepared.valid().forEach(pair -> errors.add(new ErrorOutput(pair.getLeft(), message)));
      return unsent(validCount, errors, rejected.size());
    }
  }

  @Override
  public String describeFailure(Throwable failure) {
    return FleakErrorText.of(failure).orElseGet(() -> uploadFailed(failure));
  }

  /** The Azure error code and HTTP status when the service answered, never its message. */
  private static String uploadFailed(Throwable failure) {
    BlobStorageException serviceFailure =
        ExceptionUtils.throwableOfType(failure, BlobStorageException.class);
    if (serviceFailure == null) {
      return UPLOAD_FAILED;
    }
    BlobErrorCode code = serviceFailure.getErrorCode();
    return DestinationErrors.describe(
        UPLOAD_FAILED, code == null ? null : code.toString(), serviceFailure.getStatusCode());
  }

  private BatchTempFiles writeTempFiles(List<Pair<RecordFleakData, RecordFleakData>> pairs)
      throws Exception {
    try {
      return BatchTempFiles.write(
          fileWriter, pairs.stream().map(Pair::getRight).toList(), tempDirectory);
    } catch (Exception e) {
      throw boundedHooks == null ? new TempFileWriteException(TEMP_FILE_FAILED, e) : e;
    }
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
            validCount, 0, rejectedCount, validCount, rejectedCount, VALIDATION_REASON));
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

  /**
   * Writes each record to a file of its own, for a parked batch the writer refuses although every
   * record passed its validation, as some Parquet values do.
   */
  private List<Pair<RecordFleakData, RecordFleakData>> writableRecords(
      List<Pair<RecordFleakData, RecordFleakData>> batch, List<ErrorOutput> rejected)
      throws Exception {
    List<Pair<RecordFleakData, RecordFleakData>> writable = new ArrayList<>();
    for (Pair<RecordFleakData, RecordFleakData> pair : batch) {
      try {
        writeTempFiles(List.of(pair)).close();
        writable.add(pair);
      } catch (TempFileWriteException e) {
        if (TempFileWriteException.storageFailure(e).isPresent()) {
          throw e;
        }
        rejected.add(
            new ErrorOutput(
                pair.getLeft(), "Record could not be written: " + e.getCause().getMessage()));
      }
    }
    return writable;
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
                VALIDATION_REASON);
    return new SimpleSinkCommand.FlushResult(
        uploaded.successCount(), uploaded.flushedDataSize(), rejected, outcome);
  }

  private SimpleSinkCommand.FlushResult uploadWithRetry(
      List<File> tempFiles, String baseName, int recordCount) {
    int attempt = 0;
    while (true) {
      attempt++;
      try {
        long totalSize = 0;
        for (int i = 0; i < tempFiles.size(); i++) {
          if (boundedHooks != null) boundedHooks.control().checkpoint();
          File tempFile = tempFiles.get(i);
          String blobName =
              tempFiles.size() == 1
                  ? baseName + "." + fileWriter.getFileExtension()
                  : String.format("%s_part%d.%s", baseName, i, fileWriter.getFileExtension());
          containerClient.getBlobClient(blobName).uploadFromFile(tempFile.getPath(), true);
          totalSize += tempFile.length();
        }
        if (boundedHooks == null) {
          log.info(
              "Uploaded {} records to {} blob(s) in container {}",
              recordCount,
              tempFiles.size(),
              containerClient.getBlobContainerName());
        }
        return new SimpleSinkCommand.FlushResult(recordCount, totalSize, List.of());
      } catch (RuntimeException e) {
        if (isReplaying()) countFailedAttempt(e);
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

  String generateBlobNameBase() {
    ZonedDateTime utc = ZonedDateTime.now(ZoneOffset.UTC);
    String partition =
        String.format(
            "year=%04d/month=%02d/day=%02d/%s",
            utc.getYear(), utc.getMonthValue(), utc.getDayOfMonth(), UUID.randomUUID());
    return blobNamePrefix.isEmpty() ? partition : blobNamePrefix + "/" + partition;
  }

  Path tempDirectory() {
    return tempDirectory;
  }

  @Override
  public void close() {
    stopFlushTimer();
    List<Pair<RecordFleakData, RecordFleakData>> remaining = swapBufferIfNotEmpty();
    if (!remaining.isEmpty()) {
      log.info("Flushing {} remaining records on close", remaining.size());
      handleOutOfBandFlushErrors(executeFlushOutOfBand(remaining, Map.of()));
    }
    if (dlqWriter != null) {
      try {
        dlqWriter.close();
      } catch (Exception e) {
        if (boundedHooks != null) log.warn("Bounded Azure Blob DLQ cleanup failed");
        else log.warn("Failed to close DLQ writer", e);
      }
    }
    if (tempDirectory != null) {
      try {
        FileUtils.deleteDirectory(tempDirectory.toFile());
      } catch (IOException e) {
        if (boundedHooks != null) log.warn("Bounded Azure Blob temporary directory cleanup failed");
        else log.warn("Failed to cleanup temp directory: {}", tempDirectory, e);
      }
    }
  }
}
