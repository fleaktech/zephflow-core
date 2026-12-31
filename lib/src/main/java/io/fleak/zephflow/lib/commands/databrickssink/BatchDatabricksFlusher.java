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
package io.fleak.zephflow.lib.commands.databrickssink;

import com.databricks.sdk.WorkspaceClient;
import com.databricks.sdk.core.DatabricksError;
import com.databricks.sdk.service.sql.StatementState;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import io.delta.kernel.types.StructType;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.execution.EffectOutcome;
import io.fleak.zephflow.api.execution.ExecutionStoppedException;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.databrickssink.DatabricksSqlExecutor.CopyIntoStats;
import io.fleak.zephflow.lib.commands.databrickssink.DatabricksSqlExecutor.StatementExecutionException;
import io.fleak.zephflow.lib.commands.sink.AbstractBufferedFlusher;
import io.fleak.zephflow.lib.commands.sink.BoundedFlushException;
import io.fleak.zephflow.lib.commands.sink.DestinationErrors;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.TempFileWriteException;
import io.fleak.zephflow.lib.commands.sink.TerminationBound.TerminationDeadlineException;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.parquet.ColumnarBatchConverter;
import io.fleak.zephflow.lib.parquet.InvalidRecordException;
import java.io.File;
import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.*;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.lang3.tuple.Pair;

@Slf4j
public class BatchDatabricksFlusher extends AbstractBufferedFlusher<Map<String, Object>> {

  private static final int MAX_UPLOAD_RETRIES = 3;

  private final DatabricksSinkDto.Config config;
  private final DatabricksParquetWriter parquetWriter;
  private final DatabricksVolumeUploader volumeUploader;
  private final DatabricksSqlExecutor sqlExecutor;
  private final Path tempDirectory;
  private final StructType schema;

  private final ReentrantLock flushLock = new ReentrantLock();
  private ParkedChunk parkedChunk;
  private volatile boolean closed = false;

  public BatchDatabricksFlusher(
      DatabricksSinkDto.Config config,
      WorkspaceClient workspaceClient,
      Path tempDirectory,
      DlqWriter dlqWriter,
      JobContext jobContext,
      @NonNull FleakCounter sinkOutputCounter,
      @NonNull FleakCounter outputSizeCounter,
      @NonNull FleakCounter sinkErrorCounter,
      String nodeId) {
    super(dlqWriter, jobContext, nodeId, sinkOutputCounter, outputSizeCounter, sinkErrorCounter);
    this.config = config;
    schema = AvroToDeltaSchemaConverter.parse(config.getAvroSchema());
    this.parquetWriter = new DatabricksParquetWriter(schema);
    this.volumeUploader = new DatabricksVolumeUploader(workspaceClient, boundedHooks != null);
    this.sqlExecutor =
        new DatabricksSqlExecutor(workspaceClient, config.getWarehouseId(), boundedHooks != null);
    this.tempDirectory = tempDirectory;

    if (boundedHooks == null)
      log.info(
          "BatchDatabricksFlusher initialized: batchSize={}, flushInterval={}ms, table={}",
          config.getBatchSize(),
          config.getFlushIntervalMillis(),
          config.getTableName());
  }

  // Package-private constructor for testing with injected dependencies (no timer, no test mode)
  @VisibleForTesting
  BatchDatabricksFlusher(
      DatabricksSinkDto.Config config,
      DatabricksParquetWriter parquetWriter,
      DatabricksVolumeUploader volumeUploader,
      DatabricksSqlExecutor sqlExecutor,
      Path tempDirectory,
      DlqWriter dlqWriter,
      StructType schema,
      @NonNull FleakCounter sinkOutputCounter,
      @NonNull FleakCounter outputSizeCounter,
      @NonNull FleakCounter sinkErrorCounter,
      String nodeId) {
    this(
        config,
        parquetWriter,
        volumeUploader,
        sqlExecutor,
        tempDirectory,
        dlqWriter,
        schema,
        sinkOutputCounter,
        outputSizeCounter,
        sinkErrorCounter,
        nodeId,
        null);
  }

  @VisibleForTesting
  BatchDatabricksFlusher(
      DatabricksSinkDto.Config config,
      DatabricksParquetWriter parquetWriter,
      DatabricksVolumeUploader volumeUploader,
      DatabricksSqlExecutor sqlExecutor,
      Path tempDirectory,
      DlqWriter dlqWriter,
      StructType schema,
      FleakCounter sinkOutputCounter,
      FleakCounter outputSizeCounter,
      FleakCounter sinkErrorCounter,
      String nodeId,
      JobContext jobContext) {
    super(dlqWriter, jobContext, nodeId, sinkOutputCounter, outputSizeCounter, sinkErrorCounter);
    this.config = config;
    this.parquetWriter = parquetWriter;
    this.volumeUploader = volumeUploader;
    this.sqlExecutor = sqlExecutor;
    this.tempDirectory = tempDirectory;
    this.schema = schema;
    // Note: Timer not started for test constructor - tests control flushing manually
  }

  // ===== ABSTRACT METHOD IMPLEMENTATIONS =====

  @Override
  protected int getBatchSize() {
    return config.getBatchSize();
  }

  @Override
  protected SimpleSinkCommand.FlushResult doFlush(
      List<Pair<RecordFleakData, Map<String, Object>>> batch) {
    return writeBatch(batch);
  }

  /**
   * Only a replay sends this way. The store sends a chunk again until this returns, so each call
   * goes on where the last one failed; what is already loaded is not loaded again.
   */
  @Override
  protected SimpleSinkCommand.FlushResult doFlushWithRetry(
      List<Pair<RecordFleakData, Map<String, Object>>> batch) throws Exception {
    if (parkedChunk == null || !parkedChunk.continuesWith(batch)) {
      parkedChunk = new ParkedChunk();
    }
    ParkedChunk chunk = parkedChunk;
    chunk.extendTo(batch);
    while (!chunk.groups.isEmpty()) {
      if (chunk.attempt == null) {
        uploadNextGroup(chunk);
      }
      if (chunk.attempt != null) {
        loadUploadedGroup(chunk);
      }
    }
    parkedChunk = null;
    return new SimpleSinkCommand.FlushResult(chunk.loadedRecords, chunk.loadedBytes, chunk.errors);
  }

  @Override
  protected void ensureCanWriteRecord(Map<String, Object> record) throws Exception {
    Preconditions.checkNotNull(record, "Record is null");
    //noinspection EmptyTryBlock
    try (var ignored = ColumnarBatchConverter.convertToColumnarBatch(List.of(record), schema)) {
      // noop
    }
  }

  // ===== HOOK METHOD IMPLEMENTATIONS =====

  @Override
  protected void beforeFlush() {
    if (closed) {
      throw new IllegalStateException("Flusher is closed");
    }
  }

  @Override
  protected void beforeWrite() {
    flushLock.lock();
  }

  @Override
  protected void afterWrite() {
    flushLock.unlock();
  }

  // ===== TIMER CONFIGURATION =====

  @Override
  protected long getFlushIntervalMs() {
    return config.getFlushIntervalMillis();
  }

  @Override
  protected String getSchedulerThreadName() {
    return "BatchDatabricksFlusher-Flush";
  }

  /** Ends the write at the termination deadline once termination starts; the batch then fails. */
  @Override
  protected SimpleSinkCommand.FlushResult doFlushWithRecovery(
      List<Pair<RecordFleakData, Map<String, Object>>> batch) {
    try {
      return boundedByTermination(() -> writeBatch(batch));
    } catch (TerminationDeadlineException cutShort) {
      return failedBatch(batch, cutShort);
    } catch (RuntimeException failure) {
      throw failure;
    } catch (Exception unreachable) {
      // writeBatch throws no checked exception
      throw new IllegalStateException(unreachable);
    }
  }

  private SimpleSinkCommand.FlushResult writeBatch(
      List<Pair<RecordFleakData, Map<String, Object>>> batch) {
    List<IndexedRecord> records = new ArrayList<>(batch.size());
    for (int index = 0; index < batch.size(); index++) {
      records.add(new IndexedRecord(index, batch.get(index)));
    }
    FlushAccumulator accumulator = new FlushAccumulator(batch.size(), boundedHooks != null);
    try {
      if (!writeAndDeliver(records, UUID.randomUUID().toString(), accumulator)) {
        accumulator.fail(records, "Delivery not attempted after an operational failure");
      }
    } catch (ExecutionStoppedException stopped) {
      throw new BoundedFlushException(accumulator.result(), stopped);
    }
    return accumulator.result();
  }

  private boolean writeAndDeliver(
      List<IndexedRecord> records, String batchId, FlushAccumulator accumulator) {
    if (records.isEmpty()) {
      return true;
    }
    List<PreparedFiles> prepared = new ArrayList<>();
    try {
      generateParquet(records, prepared, accumulator);
      List<IndexedRecord> validRecords =
          prepared.stream().flatMap(files -> files.records().stream()).toList();
      return validRecords.isEmpty()
          || deliverPrepared(validRecords, prepared, batchId, accumulator);
    } catch (ExecutionStoppedException stopped) {
      throw stopped;
    } catch (Exception failure) {
      if (boundedHooks != null) log.error("Bounded Databricks Parquet generation failed");
      else log.error("Parquet generation failed for batch {}", batchId, failure);
      accumulator.fail(records, "Parquet generation failed");
      return false;
    } finally {
      cleanupPreparedFiles(prepared);
    }
  }

  private void generateParquet(
      List<IndexedRecord> records, List<PreparedFiles> prepared, FlushAccumulator accumulator)
      throws Exception {
    try {
      prepared.add(writeTempFilesWithRetry(() -> writeParquet(records)));
      return;
    } catch (Exception failure) {
      if (!isRecordFailure(failure)) {
        throw failure;
      }
      if (records.size() == 1) {
        accumulator.reject(records, "Parquet conversion failed: " + failure.getMessage());
        return;
      }
    }
    int midpoint = records.size() / 2;
    generateParquet(records.subList(0, midpoint), prepared, accumulator);
    generateParquet(records.subList(midpoint, records.size()), prepared, accumulator);
  }

  private PreparedFiles writeParquet(List<IndexedRecord> records) throws Exception {
    Path attemptDirectory = null;
    try {
      Files.createDirectories(tempDirectory);
      attemptDirectory = Files.createTempDirectory(tempDirectory, "attempt-");
      List<Map<String, Object>> values =
          records.stream().map(record -> record.pair().getRight()).toList();
      List<File> files = List.copyOf(parquetWriter.writeParquetFiles(values, attemptDirectory));
      if (files.isEmpty()) {
        throw new IllegalStateException("Parquet writer produced no files for a nonempty group");
      }
      long bytes = 0;
      for (File file : files) {
        bytes += Files.size(file.toPath());
      }
      return new PreparedFiles(attemptDirectory, files, records, bytes);
    } catch (Exception failure) {
      try {
        if (attemptDirectory != null) deleteLocalDirectory(attemptDirectory);
      } catch (Exception cleanupFailure) {
        // Not suppressed in the failure, where it would read as a disk that refused the write
        if (boundedHooks != null) log.warn("Bounded Databricks local cleanup failed");
        else
          log.warn("Failed to clean local attempt directory {}", attemptDirectory, cleanupFailure);
      }
      throw isRecordFailure(failure)
          ? failure
          : new TempFileWriteException("Parquet generation failed", failure);
    }
  }

  private static boolean isRecordFailure(Throwable failure) {
    return ExceptionUtils.indexOfType(failure, InvalidRecordException.class) >= 0
        && TempFileWriteException.storageFailure(failure).isEmpty();
  }

  private boolean deliverPrepared(
      List<IndexedRecord> records,
      List<PreparedFiles> prepared,
      String batchId,
      FlushAccumulator accumulator) {
    if (boundedHooks != null) boundedHooks.control().checkpoint();
    String attemptId = batchId + "-" + UUID.randomUUID();
    AttemptPhase phase = AttemptPhase.UPLOAD;
    boolean preserveRemoteFiles = false;
    StatementExecutionException rejection;
    try {
      List<File> files = prepared.stream().flatMap(group -> group.files().stream()).toList();
      UploadResult upload =
          uploadFilesWithRetry(files, attemptId, () -> accumulator.attempt(records));
      for (int round = 1;
          !upload.failedFiles().isEmpty() && keepsRetryingUntilDelivered(upload.lastFailure());
          round++) {
        awaitRetry(round, upload.lastFailure());
        upload =
            uploadFilesWithRetry(
                upload.failedFiles(), attemptId, () -> accumulator.attempt(records));
      }
      if (!upload.failedFiles().isEmpty()) {
        accumulator.fail(records, failed(AttemptPhase.UPLOAD, upload.lastFailure()));
        return false;
      }
      phase = AttemptPhase.VALIDATE;
      validateCopyIntoWithRetry(attemptId, config.getCopyOptions());
      phase = AttemptPhase.COPY;
      CopyIntoStats stats = copyIntoWithRetry(attemptId);
      long bytes = prepared.stream().mapToLong(PreparedFiles::bytes).sum();
      accumulator.commit(records, stats, bytes);
      if (!stats.rowsLoadedKnown()) {
        log.warn(
            "COPY INTO committed for batch {}, attempt {}, but row count is unavailable",
            batchId,
            attemptId);
      }
      return true;
    } catch (StatementExecutionException failure) {
      if (phase != AttemptPhase.VALIDATE
          || failure.state() != StatementState.FAILED
          || failure.outcomeUnknown()) {
        preserveRemoteFiles = phase == AttemptPhase.COPY;
        accumulator.fail(records, failed(phase, failure));
        if (preserveRemoteFiles) {
          if (boundedHooks != null)
            log.warn("Bounded Databricks COPY source retained after uncertain outcome");
          else
            log.warn(
                "Preserving COPY source: batch={}, attempt={}, statement={}, path={}",
                batchId,
                attemptId,
                failure.statementId(),
                buildBatchDirectoryPath(attemptId));
        }
        return false;
      }
      rejection = failure;
    } catch (ExecutionStoppedException stopped) {
      preserveRemoteFiles = phase == AttemptPhase.COPY;
      throw stopped;
    } catch (Exception failure) {
      preserveRemoteFiles = phase == AttemptPhase.COPY;
      accumulator.fail(records, failed(phase, failure));
      if (preserveRemoteFiles) {
        if (boundedHooks != null)
          log.warn("Bounded Databricks COPY source retained after uncertain outcome");
        else
          log.warn(
              "Preserving COPY source after unknown outcome: batch={}, attempt={}, path={}",
              batchId,
              attemptId,
              buildBatchDirectoryPath(attemptId));
      }
      return false;
    } finally {
      cleanupPreparedFiles(prepared);
      if (!preserveRemoteFiles) {
        cleanupRemoteBatchDirectory(attemptId);
      }
    }

    if (records.size() == 1) {
      accumulator.reject(records, refusedMessage(rejection));
      return true;
    }
    int midpoint = records.size() / 2;
    return writeAndDeliver(records.subList(0, midpoint), batchId, accumulator)
        && writeAndDeliver(records.subList(midpoint, records.size()), batchId, accumulator);
  }

  private static String refusedMessage(StatementExecutionException refusal) {
    return DestinationErrors.describe(
        "COPY INTO validation rejected the record", refusal.statementCodes());
  }

  private void uploadNextGroup(ParkedChunk chunk) throws Exception {
    List<IndexedRecord> group = chunk.groups.getFirst();
    List<PreparedFiles> prepared = new ArrayList<>();
    FlushAccumulator refused = new FlushAccumulator(chunk.records.size(), false);
    try {
      try {
        generateParquet(group, prepared, refused);
      } catch (Exception failure) {
        if (keepsForReplay(failure) && !isEncoderFailure(failure)) {
          throw failure;
        }
        log.error("Parquet generation failed for {} parked records", group.size(), failure);
        refused.fail(group, "Parquet generation failed");
        prepared.forEach(this::deletePreparedFiles);
        prepared.clear();
      }
      List<IndexedRecord> valid =
          prepared.stream().flatMap(files -> files.records().stream()).toList();
      if (!valid.isEmpty()) {
        chunk.attempt = uploadParked(valid, prepared);
      }
      chunk.errors.addAll(refused.result().errorOutputList());
      chunk.groups.removeFirst();
      if (!valid.isEmpty()) {
        chunk.groups.addFirst(valid);
      }
    } finally {
      prepared.forEach(this::deletePreparedFiles);
    }
  }

  private static boolean isEncoderFailure(Exception failure) {
    return failure instanceof TempFileWriteException
        && TempFileWriteException.storageFailure(failure).isEmpty();
  }

  private ParkedAttempt uploadParked(List<IndexedRecord> records, List<PreparedFiles> prepared) {
    String attemptId = UUID.randomUUID().toString();
    List<File> files = prepared.stream().flatMap(group -> group.files().stream()).toList();
    UploadResult upload = uploadFilesWithRetry(files, attemptId, () -> {});
    if (!upload.failedFiles().isEmpty()) {
      deleteRemoteBatchDirectory(attemptId);
      throw keptParked(AttemptPhase.UPLOAD, upload.lastFailure());
    }
    return new ParkedAttempt(
        attemptId, records, prepared.stream().mapToLong(PreparedFiles::bytes).sum());
  }

  private void loadUploadedGroup(ParkedChunk chunk) {
    ParkedAttempt attempt = chunk.attempt;
    try {
      if (!attempt.validated) {
        validateCopyIntoWithRetry(attempt.id, withForceOff(config.getCopyOptions()));
        attempt.validated = true;
      }
      copyParked(attempt);
    } catch (StatementExecutionException failure) {
      if (attempt.validated && DatabricksStatementFailures.committed(failure)) {
        log.warn("COPY INTO loaded {} and then failed: {}", attempt.id, failure.getMessage());
      } else if (DatabricksStatementFailures.refusesRecord(failure)) {
        chunk.isolateRefusedRecord(failure);
        cleanupRemoteBatchDirectory(attempt.id);
        return;
      } else {
        if (DatabricksStatementFailures.filesAreGone(failure)) {
          chunk.attempt = null;
          deleteRemoteBatchDirectory(attempt.id);
        }
        throw keptParked(attempt.validated ? AttemptPhase.COPY : AttemptPhase.VALIDATE, failure);
      }
    } catch (RuntimeException failure) {
      throw keptParked(attempt.validated ? AttemptPhase.COPY : AttemptPhase.VALIDATE, failure);
    }
    chunk.attemptLoaded();
    cleanupRemoteBatchDirectory(attempt.id);
  }

  /**
   * A COPY INTO that may still run is awaited. Any other is sent again from the same folder, where
   * it skips the files an earlier one loaded. {@code force} would load them twice, and has nothing
   * else to reload in a folder of the sink's own.
   */
  private void copyParked(ParkedAttempt attempt) {
    try {
      if (attempt.runningStatementId != null) {
        sqlExecutor.awaitCopyIntoWithStats(attempt.runningStatementId);
      } else {
        sqlExecutor.executeCopyIntoWithStats(
            config.getTableName(),
            buildBatchDirectoryPath(attempt.id) + "/*.parquet",
            withForceOff(config.getCopyOptions()),
            config.getFormatOptions());
      }
    } catch (StatementExecutionException failure) {
      if (!ranAndFailed(failure)) countFailedAttempt(failure);
      attempt.runningStatementId =
          DatabricksStatementFailures.mayStillRun(failure) ? failure.statementId() : null;
      throw failure;
    }
  }

  /** Turned off, not left out: without any option the executor would merge schemas. */
  private static Map<String, String> withForceOff(Map<String, String> copyOptions) {
    Map<String, String> options = new LinkedHashMap<>(copyOptions);
    options.replaceAll((option, value) -> option.equalsIgnoreCase("force") ? "false" : value);
    return options;
  }

  private DestinationFailureException keptParked(AttemptPhase phase, Exception failure) {
    DestinationFailureException kept =
        new DestinationFailureException(failed(phase, failure), failure, List.of());
    // The other failures were counted by the attempt
    if (ranAndFailed(failure)) countFailedAttempt(kept);
    return kept;
  }

  /** Validation loads nothing, so an operational failure is safe to retry until it succeeds. */
  private void validateCopyIntoWithRetry(String attemptId, Map<String, String> copyOptions) {
    for (int round = 1; ; round++) {
      if (boundedHooks != null) boundedHooks.control().checkpoint();
      try {
        sqlExecutor.validateCopyInto(
            config.getTableName(),
            buildBatchDirectoryPath(attemptId) + "/*.parquet",
            copyOptions,
            config.getFormatOptions());
        return;
      } catch (RuntimeException failure) {
        countFailedAttempt(failure);
        if (!keepsRetryingUntilDelivered(failure)) {
          throw failure;
        }
        awaitRetry(round, failure);
      }
    }
  }

  /**
   * COPY INTO skips files it already loaded, so retrying an outage against the same attempt
   * directory cannot load twice. A statement whose outcome is unknown may still be running, so it
   * is awaited rather than submitted again. With {@code force} files are reloaded, and a statement
   * that ran and failed loaded nothing, so neither is retried.
   */
  private CopyIntoStats copyIntoWithRetry(String attemptId) {
    boolean reloadsLoadedFiles = forcesReload(config.getCopyOptions());
    String unfinishedStatementId = null;
    for (int round = 1; ; round++) {
      if (boundedHooks != null) boundedHooks.control().checkpoint();
      try {
        return unfinishedStatementId == null
            ? sqlExecutor.executeCopyIntoWithStats(
                config.getTableName(),
                buildBatchDirectoryPath(attemptId) + "/*.parquet",
                config.getCopyOptions(),
                config.getFormatOptions())
            : sqlExecutor.awaitCopyIntoWithStats(unfinishedStatementId);
      } catch (RuntimeException failure) {
        // A statement that ran and failed rejected the records; Databricks itself was reachable.
        if (!ranAndFailed(failure)) countFailedAttempt(failure);
        if (reloadsLoadedFiles || ranAndFailed(failure) || !keepsRetryingUntilDelivered(failure)) {
          throw failure;
        }
        if (failure instanceof StatementExecutionException statement) {
          unfinishedStatementId = statement.state() == null ? statement.statementId() : null;
        }
        awaitRetry(round, failure);
      }
    }
  }

  private static boolean ranAndFailed(Exception failure) {
    return failure instanceof StatementExecutionException statement
        && statement.state() == StatementState.FAILED;
  }

  private static boolean forcesReload(Map<String, String> copyOptions) {
    return copyOptions.entrySet().stream()
        .anyMatch(
            option ->
                option.getKey().equalsIgnoreCase("force")
                    && Boolean.parseBoolean(option.getValue().trim()));
  }

  private enum AttemptPhase {
    UPLOAD,
    VALIDATE,
    COPY
  }

  /**
   * The phase's sentence plus what Fleak or Databricks said about the failure: a statement's own
   * sentence, or the Databricks error code and HTTP status. Never the service's text, which names
   * volume paths and workspace URLs.
   */
  private static String failed(AttemptPhase phase, Throwable failure) {
    String sentence =
        switch (phase) {
          case UPLOAD -> "Databricks upload failed";
          case VALIDATE -> "COPY INTO validation failed";
          case COPY -> "COPY INTO delivery outcome unknown";
        };
    if (failure instanceof StatementExecutionException statementFailure) {
      return sentence + ": " + statementFailure.getMessage();
    }
    DatabricksError serviceFailure = ExceptionUtils.throwableOfType(failure, DatabricksError.class);
    if (serviceFailure == null) {
      return sentence;
    }
    Integer status = serviceFailure.getStatusCode() > 0 ? serviceFailure.getStatusCode() : null;
    return DestinationErrors.describe(sentence, serviceFailure.getErrorCode(), status);
  }

  private void cleanupPreparedFiles(List<PreparedFiles> prepared) {
    if (!config.isCleanupAfterCopy()) {
      return;
    }
    prepared.forEach(this::deletePreparedFiles);
  }

  private void deletePreparedFiles(PreparedFiles files) {
    try {
      deleteLocalDirectory(files.directory());
    } catch (Exception failure) {
      if (boundedHooks != null) log.warn("Bounded Databricks local cleanup failed");
      else log.warn("Failed to clean local attempt directory {}", files.directory(), failure);
    }
  }

  private static void deleteLocalDirectory(Path directory) throws IOException {
    if (!Files.exists(directory)) {
      return;
    }
    try (var paths = Files.walk(directory)) {
      for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
        Files.deleteIfExists(path);
      }
    }
  }

  private UploadResult uploadFilesWithRetry(
      List<File> files, String batchId, Runnable beforeUpload) {
    List<String> uploadedPaths = new ArrayList<>();
    List<File> failedFiles = new ArrayList<>();
    Exception lastFailure = null;

    for (File file : files) {
      boolean uploaded = false;
      Exception lastException = null;
      int attemptsMade = 0;

      for (int attempt = 0; attempt < MAX_UPLOAD_RETRIES; attempt++) {
        if (boundedHooks != null) boundedHooks.control().checkpoint();
        attemptsMade++;
        try {
          String remotePath = buildRemotePath(file, batchId);
          beforeUpload.run();
          volumeUploader.uploadFile(file, remotePath);
          uploadedPaths.add(remotePath);
          uploaded = true;

          if (attempt > 0) {
            log.info("Upload succeeded on attempt {} for file: {}", attempt + 1, file.getName());
          }
          break;

        } catch (Exception e) {
          lastException = e;
          countFailedAttempt(e);
          if (boundedHooks != null) break;
          long delay = INITIAL_RETRY_DELAY_MS * (long) Math.pow(2, attempt);

          if (attempt < MAX_UPLOAD_RETRIES - 1) {
            log.warn(
                "Upload attempt {} failed for {}, retrying in {}ms: {}",
                attempt + 1,
                file.getName(),
                delay,
                e.getMessage());
            try {
              Thread.sleep(delay);
            } catch (InterruptedException ie) {
              Thread.currentThread().interrupt();
              break;
            }
          }
        }
      }

      if (!uploaded) {
        if (boundedHooks != null) log.error("Bounded Databricks upload failed");
        else
          log.error(
              "Failed to upload {} after {} attempts: {}",
              file.getName(),
              attemptsMade,
              lastException.getMessage());
        failedFiles.add(file);
        lastFailure = lastException;
      }
    }

    return new UploadResult(uploadedPaths, failedFiles, lastFailure);
  }

  private String buildRemotePath(File file, String batchId) {
    String volumePath = config.getVolumePath();
    if (!volumePath.endsWith("/")) {
      volumePath += "/";
    }
    return volumePath + batchId + "/" + file.getName();
  }

  private String buildBatchDirectoryPath(String batchId) {
    String volumePath = config.getVolumePath();
    if (!volumePath.endsWith("/")) {
      volumePath += "/";
    }
    return volumePath + batchId;
  }

  private void cleanupRemoteBatchDirectory(String batchId) {
    if (!config.isCleanupAfterCopy()) {
      log.debug("Cleanup disabled, keeping remote batch directory: {}", batchId);
      return;
    }
    deleteRemoteBatchDirectory(batchId);
  }

  private void deleteRemoteBatchDirectory(String batchId) {
    try {
      String batchDirectory = buildBatchDirectoryPath(batchId);
      volumeUploader.deleteDirectory(batchDirectory);
      if (boundedHooks == null) log.debug("Cleaned up remote batch directory: {}", batchDirectory);
    } catch (Exception e) {
      if (boundedHooks != null) log.warn("Bounded Databricks remote cleanup failed");
      else log.warn("Failed to cleanup remote batch directory {}: {}", batchId, e.getMessage());
    }
  }

  @Override
  public void close() throws IOException {
    if (closed) {
      return;
    }
    closed = true;

    log.info("Closing BatchDatabricksFlusher...");
    try {
      if (boundedHooks != null) discardPendingRecords();
      stopFlushTimer();

      List<Pair<RecordFleakData, Map<String, Object>>> snapshot = swapBufferIfNotEmpty();

      if (snapshot != null) {
        log.info("Flushing {} remaining records during close", snapshot.size());
        handleOutOfBandFlushErrors(executeFlushOutOfBand(snapshot, Map.of()));
      }

      // Acquire flushLock to ensure any in-progress scheduled flush completes
      // before we clean up temp files it may be using
      flushLock.lock();
      try {
        deleteTemporaryFiles();
      } finally {
        flushLock.unlock();
      }
    } finally {
      closeDeadLetterWriter();
    }

    log.info("BatchDatabricksFlusher closed successfully");
  }

  /** A copy that outlived the termination deadline may be deleting its own files meanwhile. */
  private void deleteTemporaryFiles() {
    try {
      Files.walkFileTree(
          tempDirectory,
          new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) {
              return deleteTemporaryFile(file);
            }

            @Override
            public FileVisitResult visitFileFailed(Path file, IOException failure) {
              return deleteTemporaryFile(file);
            }

            @Override
            public FileVisitResult postVisitDirectory(Path directory, IOException failure) {
              return deleteTemporaryFile(directory);
            }
          });
    } catch (IOException | RuntimeException failure) {
      warnLocalCleanupFailed(tempDirectory, failure);
    }
  }

  private FileVisitResult deleteTemporaryFile(Path path) {
    try {
      Files.deleteIfExists(path);
    } catch (IOException failure) {
      warnLocalCleanupFailed(path, failure);
    }
    return FileVisitResult.CONTINUE;
  }

  private void warnLocalCleanupFailed(Path path, Exception failure) {
    if (boundedHooks != null) log.warn("Bounded Databricks local cleanup failed");
    else log.warn("Failed to delete {}", path, failure);
  }

  private void closeDeadLetterWriter() {
    if (dlqWriter == null) {
      return;
    }
    try {
      dlqWriter.close();
    } catch (IOException | RuntimeException failure) {
      if (boundedHooks != null) log.warn("Bounded Databricks DLQ cleanup failed");
      else log.warn("Failed to close DLQ writer", failure);
    }
  }

  private record IndexedRecord(int index, Pair<RecordFleakData, Map<String, Object>> pair) {}

  private record PreparedFiles(
      Path directory, List<File> files, List<IndexedRecord> records, long bytes) {}

  /** What a replay settled of the chunk the store keeps sending, until all of it is settled. */
  private static final class ParkedChunk {
    private final List<Pair<RecordFleakData, Map<String, Object>>> records = new ArrayList<>();
    private final Deque<List<IndexedRecord>> groups = new ArrayDeque<>();
    private final List<ErrorOutput> errors = new ArrayList<>();
    // Holds the records of the first group
    private ParkedAttempt attempt;
    private int loadedRecords;
    private long loadedBytes;

    /** A chunk that was not full comes back with the records stored since. */
    private boolean continuesWith(List<Pair<RecordFleakData, Map<String, Object>>> batch) {
      return batch.size() >= records.size()
          && IntStream.range(0, records.size())
              .allMatch(index -> records.get(index).getLeft().equals(batch.get(index).getLeft()));
    }

    private void extendTo(List<Pair<RecordFleakData, Map<String, Object>>> batch) {
      List<IndexedRecord> added =
          IntStream.range(records.size(), batch.size())
              .mapToObj(index -> new IndexedRecord(index, batch.get(index)))
              .toList();
      if (added.isEmpty()) {
        return;
      }
      added.forEach(record -> records.add(record.pair()));
      boolean lastGroupIsUploaded = groups.size() == 1 && attempt != null;
      if (groups.isEmpty() || lastGroupIsUploaded) {
        groups.addLast(added);
      } else {
        groups.addLast(Stream.concat(groups.removeLast().stream(), added.stream()).toList());
      }
    }

    private void attemptLoaded() {
      loadedRecords += attempt.records.size();
      loadedBytes += attempt.bytes;
      groups.removeFirst();
      attempt = null;
    }

    private void isolateRefusedRecord(StatementExecutionException refusal) {
      List<IndexedRecord> refused = groups.removeFirst();
      attempt = null;
      if (refused.size() == 1) {
        errors.add(new ErrorOutput(refused.getFirst().pair().getLeft(), refusedMessage(refusal)));
        return;
      }
      int midpoint = refused.size() / 2;
      groups.addFirst(refused.subList(midpoint, refused.size()));
      groups.addFirst(refused.subList(0, midpoint));
    }
  }

  /** Files in the volume that wait to be loaded. */
  private static final class ParkedAttempt {
    private final String id;
    private final List<IndexedRecord> records;
    private final long bytes;
    private boolean validated;
    private String runningStatementId;

    private ParkedAttempt(String id, List<IndexedRecord> records, long bytes) {
      this.id = id;
      this.records = records;
      this.bytes = bytes;
    }
  }

  private static final class FlushAccumulator {
    private final boolean[] completed;
    private final ErrorOutput[] errors;
    private final boolean bounded;
    private final boolean[] attempted;
    private long rejected;
    private long attemptedRejected;
    private boolean rowsLoadedKnown = true;
    private long rowsLoaded;
    private long bytes;

    private FlushAccumulator(int size, boolean bounded) {
      completed = new boolean[size];
      errors = new ErrorOutput[size];
      attempted = new boolean[size];
      this.bounded = bounded;
    }

    private void attempt(List<IndexedRecord> records) {
      records.forEach(record -> attempted[record.index()] = true);
    }

    private void reject(List<IndexedRecord> records, String message) {
      for (var record : records) {
        if (!completed[record.index()]) {
          rejected++;
          if (attempted[record.index()]) attemptedRejected++;
        }
      }
      complete(records, message, false);
    }

    private void fail(List<IndexedRecord> records, String message) {
      complete(records, message, true);
    }

    private void complete(List<IndexedRecord> records, String message, boolean destinationFailure) {
      for (IndexedRecord record : records) {
        if (!completed[record.index()]) {
          completed[record.index()] = true;
          errors[record.index()] =
              new ErrorOutput(record.pair().getLeft(), message, destinationFailure);
        }
      }
    }

    private void commit(List<IndexedRecord> records, CopyIntoStats stats, long writtenBytes) {
      for (IndexedRecord record : records) {
        completed[record.index()] = true;
      }
      if (stats.rowsLoadedKnown()) {
        rowsLoaded += stats.rowsLoaded();
      } else {
        rowsLoadedKnown = false;
      }
      bytes += writtenBytes;
    }

    private SimpleSinkCommand.FlushResult result() {
      var retainedErrors = Arrays.stream(errors).filter(Objects::nonNull).toList();
      if (!bounded)
        return new SimpleSinkCommand.FlushResult((int) rowsLoaded, bytes, retainedErrors);
      long attemptedCount = 0;
      for (int index = 0; index < attempted.length; index++) {
        if (attempted[index]) {
          attemptedCount++;
        }
      }
      long notAttempted = attempted.length - attemptedCount;
      // Conversion failures are definite and unsent. Other failed sends remain uncertain.
      EffectOutcome outcome =
          rowsLoadedKnown
              ? EffectOutcome.counted(
                  attemptedCount,
                  rowsLoaded,
                  rejected,
                  Math.max(0, attemptedCount - rowsLoaded - attemptedRejected),
                  notAttempted,
                  "copy_into_rows")
              : new EffectOutcome(
                  attemptedCount,
                  null,
                  rejected,
                  null,
                  notAttempted,
                  "copy_into_rows_unavailable",
                  rowsLoaded > 0 ? EffectOutcome.Delivery.PARTIAL : EffectOutcome.Delivery.UNKNOWN);
      return new SimpleSinkCommand.FlushResult((int) rowsLoaded, bytes, retainedErrors, outcome);
    }
  }

  private record UploadResult(
      List<String> uploadedPaths, List<File> failedFiles, Exception lastFailure) {}
}
