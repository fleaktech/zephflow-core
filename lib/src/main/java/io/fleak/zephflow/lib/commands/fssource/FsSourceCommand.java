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
package io.fleak.zephflow.lib.commands.fssource;

import static io.fleak.zephflow.lib.utils.MiscUtils.*;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.filedecode.HeapDecodeLimits;
import io.fleak.zephflow.lib.commands.filedecode.UnitRun.Counters;
import io.fleak.zephflow.lib.commands.fssource.api.*;
import io.fleak.zephflow.lib.commands.fssource.backend.azblob.AzureBackendConfig;
import io.fleak.zephflow.lib.commands.fssource.backend.gcs.GcsBackendConfig;
import io.fleak.zephflow.lib.commands.fssource.backend.local.LocalFsBackendConfig;
import io.fleak.zephflow.lib.commands.fssource.backend.s3.S3BackendConfig;
import io.fleak.zephflow.lib.commands.fssource.backend.sftp.SftpBackendConfig;
import io.fleak.zephflow.lib.commands.fssource.checkpoint.CheckpointClient;
import io.fleak.zephflow.lib.commands.fssource.checkpoint.FsCheckpoint;
import io.fleak.zephflow.lib.commands.fssource.checkpoint.FsCheckpointStore;
import io.fleak.zephflow.lib.commands.fssource.util.Partitioner;
import io.fleak.zephflow.lib.commands.fssource.util.PendingFile;
import io.fleak.zephflow.lib.commands.fssource.util.PendingFileSelector;
import io.fleak.zephflow.lib.commands.fssource.util.SourceIdHasher;
import io.fleak.zephflow.lib.commands.source.BatchEmittingConverter.Emitter;
import io.fleak.zephflow.lib.commands.source.SourcePause;
import io.fleak.zephflow.lib.credentials.AwsCredential;
import io.fleak.zephflow.lib.dlq.DeadLetterNotStoredException;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.dlq.DlqWriterFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public final class FsSourceCommand extends SourceCommand implements PausableSource {

  static final String DEFAULT_CHECKPOINT_SCOPE = "local";
  static final String SKIP_REASON_READ_ERROR = "read_error";
  static final String SKIP_REASON_DOWNSTREAM_ERROR = "downstream_error";
  static final int DEFAULT_MAX_FILES_PER_RUN = 10_000;
  static final String SKIP_REASON_FILE_TOO_LARGE = "file_too_large";

  private static final Duration LAST_WRITES_POLL = Duration.ofMillis(100);
  private static final Duration LAST_WRITES_TIMEOUT_AT_STOP = Duration.ofSeconds(3);

  private volatile boolean terminated = false;
  private volatile DlqWriter runningDlqWriter;
  private final SourcePause pause = new SourcePause();

  public FsSourceCommand(String nodeId, JobContext jobContext) {
    super(nodeId, jobContext, new FsSourceConfigParser(), new FsSourceConfigValidator());
  }

  @Override
  public String commandName() {
    return "fssource";
  }

  @Override
  public SourceType sourceType() {
    return SourceType.BATCH;
  }

  @Override
  protected ExecutionContext createExecutionContext(
      MetricClientProvider metricClientProvider,
      JobContext jobContext,
      CommandConfig commandConfig,
      String nodeId) {
    FsSourceDto.Config config = (FsSourceDto.Config) commandConfig;
    FsSourceExecutionContext executionContext = new FsSourceExecutionContext();
    try {
      open(executionContext, metricClientProvider, jobContext, config, nodeId);
    } catch (RuntimeException | Error failure) {
      closeAfterFailure(executionContext, failure);
      throw failure;
    }
    return executionContext;
  }

  private void open(
      FsSourceExecutionContext executionContext,
      MetricClientProvider metricClientProvider,
      JobContext jobContext,
      FsSourceDto.Config config,
      String nodeId) {
    executionContext.backend = FsBackendRegistry.get(config.getBackend());
    FsBackendConfig backendConfig = buildBackendConfig(config, jobContext);
    executionContext.backendConfig = backendConfig;
    executionContext.lister = executionContext.backend.createLister(backendConfig);
    executionContext.reader = executionContext.backend.createReader(backendConfig);
    executionContext.checkpointClient = buildCheckpointClient(jobContext);
    executionContext.checkpointScope = checkpointScope(jobContext);
    executionContext.replicaIndex = parseIntProperty(jobContext, JobContext.REPLICA_INDEX, 0);
    executionContext.replicaCount = parseIntProperty(jobContext, JobContext.REPLICA_COUNT, 1);

    Map<String, String> metricTags = metricTags(jobContext, nodeId);
    executionContext.dataSizeCounter =
        metricClientProvider.counter(METRIC_NAME_INPUT_EVENT_SIZE_COUNT, metricTags);
    executionContext.inputEventCounter =
        metricClientProvider.counter(METRIC_NAME_INPUT_EVENT_COUNT, metricTags);
    executionContext.deserializeFailureCounter =
        metricClientProvider.counter(METRIC_NAME_INPUT_DESER_ERR_COUNT, metricTags);
    executionContext.skippedFileCounter =
        metricClientProvider.counter(METRIC_NAME_INPUT_FILE_SKIPPED_COUNT, metricTags);
    executionContext.dlqWriter = buildDlqWriter(jobContext, metricClientProvider, metricTags);
    executionContext.localSpoolMaxBytes =
        config.getLocalSpoolMaxBytes() == null
            ? FsFileAccess.DEFAULT_LOCAL_SPOOL_MAX_BYTES
            : config.getLocalSpoolMaxBytes();
    executionContext.heapBytes = HeapDecodeLimits.nominalHeapBytes();
  }

  /**
   * Same shape as {@link io.fleak.zephflow.lib.utils.MiscUtils#basicCommandMetricTags}, minus its
   * precondition on service/env tags: a batch file read must still run when the job wasn't given
   * metric tags.
   */
  private Map<String, String> metricTags(JobContext jobContext, String nodeId) {
    Map<String, String> metricTags =
        new java.util.HashMap<>(
            jobContext.getMetricTags() == null ? Map.of() : jobContext.getMetricTags());
    metricTags.put(METRIC_TAG_COMMAND_NAME, commandName());
    metricTags.put(METRIC_TAG_NODE_ID, nodeId);
    return metricTags;
  }

  private static DlqWriter buildDlqWriter(
      JobContext jobContext,
      MetricClientProvider metricClientProvider,
      Map<String, String> metricTags) {
    JobContext.DlqConfig dlqConfig = jobContext.getDlqConfig();
    if (dlqConfig == null) {
      return null;
    }
    String keyPrefix = (String) jobContext.getOtherProperties().get(JobContext.DATA_KEY_PREFIX);
    DlqWriter dlqWriter =
        DlqWriterFactory.createDlqWriter(dlqConfig, keyPrefix, metricClientProvider, metricTags);
    dlqWriter.open();
    return dlqWriter;
  }

  private static int parseIntProperty(JobContext jobContext, String key, int defaultValue) {
    Object value = jobContext.getOtherProperties().get(key);
    if (value == null) {
      return defaultValue;
    }
    try {
      return Integer.parseInt(value.toString().trim());
    } catch (NumberFormatException numberFormatException) {
      log.warn("fs_source: unparseable {}={}; using default {}", key, value, defaultValue);
      return defaultValue;
    }
  }

  /**
   * Resolves the identity the resume checkpoint belongs to. The scheduler-provided {@link
   * JobContext#CHECKPOINT_SCOPE} keeps each workflow's progress separate over a shared folder;
   * without it the checkpoint falls back to the current job, so a run re-reads the folder rather
   * than inheriting another workflow's progress.
   */
  static String checkpointScope(JobContext jobContext) {
    Object explicitScope =
        jobContext.getOtherProperties() == null
            ? null
            : jobContext.getOtherProperties().get(JobContext.CHECKPOINT_SCOPE);
    if (explicitScope != null && !explicitScope.toString().isBlank()) {
      return explicitScope.toString().trim();
    }
    String jobId =
        jobContext.getMetricTags() == null
            ? null
            : jobContext.getMetricTags().get(METRIC_TAG_JOB_ID);
    if (jobId != null && !jobId.isBlank()) {
      log.warn(
          "fs_source: no {} in the job context; scoping the resume checkpoint to job_id={}, so this"
              + " job cannot resume a previous job's progress",
          JobContext.CHECKPOINT_SCOPE,
          jobId);
      return jobId.trim();
    }
    log.debug(
        "fs_source: no {} and no {} in the job context; using checkpoint scope {}",
        JobContext.CHECKPOINT_SCOPE,
        METRIC_TAG_JOB_ID,
        DEFAULT_CHECKPOINT_SCOPE);
    return DEFAULT_CHECKPOINT_SCOPE;
  }

  private static CheckpointClient buildCheckpointClient(JobContext jobContext) {
    Object url = jobContext.getOtherProperties().get(JobContext.CHECKPOINT_URL);
    String trimmedUrl = url == null ? null : url.toString().trim();
    if (trimmedUrl == null || trimmedUrl.isEmpty()) {
      return new CheckpointClient.InMemCheckpointClient();
    }
    return new CheckpointClient.HttpCheckpointClient(trimmedUrl);
  }

  private static FsBackendConfig buildBackendConfig(
      FsSourceDto.Config config, JobContext jobContext) {
    return switch (config.getBackend()) {
      case "file" -> new LocalFsBackendConfig(config.getRoot());
      case "s3" -> s3BackendConfig(config.getBackendConfig(), jobContext);
      case "gs" -> gcsBackendConfig(config.getBackendConfig());
      case "azblob" -> azureBackendConfig(config.getBackendConfig(), jobContext);
      case "sftp" ->
          SftpBackendConfig.from(config.getRoot(), config.getBackendConfig(), jobContext);
      default -> throw new IllegalArgumentException("Unsupported backend: " + config.getBackend());
    };
  }

  private static S3BackendConfig s3BackendConfig(
      Map<String, Object> backendConfigMap, JobContext jobContext) {
    if (backendConfigMap == null) backendConfigMap = Map.of();
    String region = (String) backendConfigMap.getOrDefault("region", "us-east-1");
    String credentialId = (String) backendConfigMap.get("credentialId");
    String endpoint = (String) backendConfigMap.get("s3EndpointOverride");
    Object credentialRequired = backendConfigMap.get("credentialRequired");
    if (credentialRequired != null && !(credentialRequired instanceof Boolean)) {
      throw new IllegalArgumentException("backendConfig.credentialRequired must be true or false");
    }
    AwsCredential credential =
        lookupAwsCredentialOpt(jobContext, credentialId, (Boolean) credentialRequired).orElse(null);
    if (credentialId != null && !credentialId.isBlank() && credential == null) {
      throw new IllegalStateException(
          "S3 credentialId '"
              + credentialId
              + "' was configured but could not be resolved in JobContext");
    }
    return new S3BackendConfig(region, credential, endpoint);
  }

  private static GcsBackendConfig gcsBackendConfig(java.util.Map<String, Object> backendConfigMap) {
    if (backendConfigMap == null) backendConfigMap = java.util.Map.of();
    String serviceAccountJson = (String) backendConfigMap.get("serviceAccountJson");
    return new GcsBackendConfig(serviceAccountJson);
  }

  private static AzureBackendConfig azureBackendConfig(
      java.util.Map<String, Object> backendConfigMap, JobContext jobContext) {
    if (backendConfigMap == null) backendConfigMap = java.util.Map.of();
    String connectionString = (String) backendConfigMap.get("connectionString");
    if (connectionString != null && !connectionString.isBlank()) {
      return new AzureBackendConfig(connectionString, null, null);
    }
    String credentialId = (String) backendConfigMap.get("credentialId");
    if (credentialId != null && !credentialId.isBlank()) {
      io.fleak.zephflow.lib.credentials.UsernamePasswordCredential credential =
          io.fleak.zephflow.lib.utils.MiscUtils.lookupUsernamePasswordCredential(
              jobContext, credentialId);
      return new AzureBackendConfig(null, credential.getUsername(), credential.getPassword());
    }
    throw new IllegalArgumentException(
        "azblob backend requires either 'connectionString' or 'credentialId' in backendConfig");
  }

  @Override
  public void execute(String user, SourceEventAcceptor eventAcceptor) throws Exception {
    FsSourceExecutionContext executionContext = (FsSourceExecutionContext) getExecutionContext();
    FsSourceDto.Config config = (FsSourceDto.Config) commandConfig;
    if (executionContext.dlqWriter != null) {
      executionContext.dlqWriter.limitRetries(DlqWriter.BATCH_RUN_RETRY_LIMIT);
      runningDlqWriter = executionContext.dlqWriter;
      if (terminated) {
        runningDlqWriter.stopRetrying();
      }
    }

    List<Integer> ownedBuckets =
        Partitioner.ownedBuckets(executionContext.replicaIndex, executionContext.replicaCount);
    Map<Integer, String> sourceIdByBucket = new HashMap<>();
    Map<Integer, FsCheckpoint> checkpointByBucket = new HashMap<>();
    for (int bucket : ownedBuckets) {
      String bucketSourceId =
          SourceIdHasher.compute(
              executionContext.checkpointScope,
              nodeId,
              config.getBackend(),
              config.getRoot(),
              config.getFileNameRegex(),
              config.getExactObjectKey(),
              bucket);
      sourceIdByBucket.put(bucket, bucketSourceId);
      checkpointByBucket.put(
          bucket, FsCheckpointStore.load(executionContext.checkpointClient, bucketSourceId));
    }

    log.info(
        "fs_source open: checkpointScope={} replica={}/{} buckets={}",
        executionContext.checkpointScope,
        executionContext.replicaIndex,
        executionContext.replicaCount,
        ownedBuckets.size());

    Pattern fileNamePattern =
        config.getFileNameRegex() == null ? null : Pattern.compile(config.getFileNameRegex());
    ListRequest listRequest =
        new ListRequest(config.getRoot(), fileNamePattern, config.getExactObjectKey());
    PendingFileSelector selector =
        new PendingFileSelector(
            config.getMaxFilesPerRun() == null
                ? DEFAULT_MAX_FILES_PER_RUN
                : config.getMaxFilesPerRun());
    long[] listedCount = {0};
    try (var stream = executionContext.lister.list(listRequest)) {
      stream
          // Counted before any filter: this is whether the root matched anything at all, not
          // whether anything was left to do. A run that lists files and filters every one of them
          // out as already-completed is the normal idle case and must stay silent.
          .peek(fileEntry -> listedCount[0]++)
          .map(
              fileEntry ->
                  new PendingFile(fileEntry, timestampFromName(fileEntry, fileNamePattern)))
          .filter(pending -> checkpointByBucket.containsKey(bucketOf(pending)))
          // Files older than their bucket's resume watermark are intentionally skipped.
          .filter(
              pending ->
                  pending
                          .timestamp()
                          .compareTo(checkpointByBucket.get(bucketOf(pending)).watermark())
                      >= 0)
          .filter(
              pending ->
                  !checkpointByBucket
                      .get(bucketOf(pending))
                      .isCompleted(pending.entry().key().urn()))
          .forEach(selector::offer);
    }
    if (listedCount[0] == 0) {
      log.warn(
          "fs_source: listing root={} matched no objects; check the root prefix and any"
              + " fileNameRegex/exactObjectKey filters",
          config.getRoot());
    }
    List<PendingFile> pendingFiles = selector.oldestFirst();
    if (selector.capped()) {
      log.info(
          "fs_source: listing exceeded maxFilesPerRun; processing the oldest {} file(s), the rest"
              + " follow on the next run",
          pendingFiles.size());
    }

    Map<Integer, Instant> ceilingByBucket = new HashMap<>();
    int emittedFileCount = 0;
    int skippedFileCount = 0;
    int abandonedFileCount = 0;

    FsFileDecoder fileDecoder =
        new FsFileDecoder(
            FsSourceConfigValidator.decoding(config),
            config.getMaxFileBytes(),
            config.getFileNameRegex() != null,
            config.getExactObjectKey() != null,
            executionContext.heapBytes,
            executionContext.localSpoolMaxBytes,
            executionContext.dlqWriter,
            nodeId,
            new Counters(
                executionContext.inputEventCounter,
                executionContext.dataSizeCounter,
                executionContext.deserializeFailureCounter));
    boolean tracesRejections = executionContext.dlqWriter != null && eventAcceptor.holdsRecords();
    Map<Integer, PendingFile> newestReadByBucket = new HashMap<>();
    EmittedFiles emittedFiles =
        new EmittedFiles(
            eventAcceptor,
            executionContext.dlqWriter,
            (file, unsaved) -> {
              int bucket = bucketOf(file);
              Instant ceiling =
                  unsaved.stream()
                      .filter(other -> bucketOf(other) == bucket)
                      .map(PendingFile::timestamp)
                      .reduce(
                          ceilingByBucket.getOrDefault(bucket, Instant.MAX),
                          FsSourceCommand::holdWatermark);
              PendingFile newest =
                  newestReadByBucket.merge(
                      bucket, file, (a, b) -> b.timestamp().isBefore(a.timestamp()) ? a : b);
              // The newest too: a file read late no longer holds back the watermark
              FsCheckpoint updated =
                  withRead(
                      withRead(checkpointByBucket.get(bucket), file, ceiling), newest, ceiling);
              checkpointByBucket.put(bucket, updated);
              FsCheckpointStore.save(
                  executionContext.checkpointClient, sourceIdByBucket.get(bucket), updated);
            });
    Emitter emitter =
        new Emitter() {
          @Override
          public void accept(List<RecordFleakData> batch) {
            if (tracesRejections) {
              emittedFiles.accept(batch);
            } else {
              eventAcceptor.accept(batch);
            }
          }

          // A file is read to its end once started, as before; terminate() is checked between
          // files.
          @Override
          public boolean stopped() {
            return false;
          }
        };
    DeferredCheckpoints deferredCheckpoints =
        new DeferredCheckpoints(executionContext.checkpointClient);
    try (FsFileAccess access =
        new FsFileAccess(
            executionContext.reader,
            "file".equals(config.getBackend()),
            executionContext.localSpoolMaxBytes)) {
      for (PendingFile pending : pendingFiles) {
        if (terminated) break;
        if (tracesRejections) {
          emittedFiles.saveHandled();
        } else {
          deferredCheckpoints.saveDelivered();
        }
        if (pause.requested()) {
          if (tracesRejections) {
            // A file whose record a node still holds is not saved
            eventAcceptor.markDelivery().awaitDelivered();
            emittedFiles.saveHandled();
          } else {
            deferredCheckpoints.saveAll(eventAcceptor);
          }
          log.info("fs_source paused");
          if (!pause.hold(() -> terminated)) break;
          log.info("fs_source resumed");
        }
        FileEntry fileEntry = pending.entry();
        int bucket = bucketOf(pending);

        FsFileDecoder.Result result;
        emittedFiles.start(pending);
        try {
          result = fileDecoder.decode(fileEntry, access, emitter);
          // The file's dead letters are stored before the checkpoint passes it
          if (executionContext.dlqWriter != null) {
            executionContext.dlqWriter.flush();
          }
        } catch (DeadLetterNotStoredException e) {
          if (!terminated) throw e;
          log.warn("fs_source stopped; the file in hand is read again: {}", e.getMessage());
          break;
        }
        switch (result) {
          case TOO_LARGE -> {
            // A retry would find the same file over the same cap, so it is done, not retried.
            countSkip(executionContext, SKIP_REASON_FILE_TOO_LARGE);
            abandonedFileCount++;
          }
          case READ_ERROR, DOWNSTREAM_ERROR -> {
            emittedFiles.readCurrentAgain();
            ceilingByBucket.merge(bucket, pending.timestamp(), FsSourceCommand::holdWatermark);
            skippedFileCount +=
                countSkip(
                    executionContext,
                    result == FsFileDecoder.Result.READ_ERROR
                        ? SKIP_REASON_READ_ERROR
                        : SKIP_REASON_DOWNSTREAM_ERROR);
            continue;
          }
          case DONE -> emittedFileCount++;
        }

        // Saved once the sinks have delivered the file, so a retry neither loses nor re-emits it.
        if (tracesRejections) {
          emittedFiles.finishCurrent();
          continue;
        }
        FsCheckpoint updated =
            withRead(
                checkpointByBucket.get(bucket),
                pending,
                ceilingByBucket.getOrDefault(bucket, Instant.MAX));
        checkpointByBucket.put(bucket, updated);
        deferredCheckpoints.add(
            eventAcceptor.markDelivery(), sourceIdByBucket.get(bucket), updated);
      }
    } catch (DeadLetterNotStoredException e) {
      if (!terminated) throw e;
      log.warn("fs_source stopped; files are read again: {}", e.getMessage());
    }
    if (tracesRejections) {
      saveLastFiles(emittedFiles, eventAcceptor);
    } else {
      deferredCheckpoints.saveAll(eventAcceptor);
    }

    if (abandonedFileCount > 0) {
      log.error(
          "fs_source run summary: scope={} replica={}/{} dropped {} file(s) over"
              + " localSpoolMaxBytes; they will not be retried. See the preceding {} errors",
          executionContext.checkpointScope,
          executionContext.replicaIndex,
          executionContext.replicaCount,
          abandonedFileCount,
          SKIP_REASON_FILE_TOO_LARGE);
    }
    if (skippedFileCount > 0) {
      // ceilingByBucket holds one entry per bucket that had an unresolved file this run: that
      // bucket's watermark cannot advance past it, so a file that can never be resolved pins it
      // forever and completedSinceWatermark stops pruning. There's no longer a single ceiling to
      // report (it's per bucket), so report its shape: how many buckets are stuck, and how old the
      // oldest stuck one is.
      Optional<Instant> earliestHeldWatermark =
          ceilingByBucket.values().stream().min(Instant::compareTo);
      log.warn(
          "fs_source run summary: scope={} replica={}/{} emitted={} skipped={} heldWatermarkBuckets={}"
              + " earliestHeldWatermark={}",
          executionContext.checkpointScope,
          executionContext.replicaIndex,
          executionContext.replicaCount,
          emittedFileCount,
          skippedFileCount,
          ceilingByBucket.size(),
          earliestHeldWatermark.map(Instant::toString).orElse("n/a"));
    }
    if (emittedFileCount == 0 && skippedFileCount > 0) {
      // Reporting success here would tell the scheduler the batch is done when nothing was read.
      // Files over localSpoolMaxBytes do not count: they are done, and a retry would find nothing
      // to do.
      throw new IllegalStateException(
          "fs_source read no files: all "
              + skippedFileCount
              + " candidate file(s) were skipped; see the preceding errors");
    }
    eventAcceptor.terminate();
  }

  /**
   * Has the nodes release what they hold and saves the files whose records were all delivered or
   * dead-lettered. A stop does not wait long for them: the others are read again.
   */
  private void saveLastFiles(EmittedFiles emittedFiles, SourceEventAcceptor eventAcceptor)
      throws Exception {
    if (emittedFiles.allSaved()) {
      return;
    }
    try {
      try {
        if (awaitLastWrites(eventAcceptor.finishWrites())) {
          eventAcceptor.markDelivery().awaitDelivered();
        }
      } catch (ExecutionException | DeliveryNotConfirmedException e) {
        if (!terminated) throw e;
        log.warn("fs_source stopped before its last records were delivered", e);
      }
      emittedFiles.saveHandled();
    } catch (DeadLetterNotStoredException | DeliveryNotConfirmedException e) {
      if (!terminated) throw e;
      log.warn("fs_source stopped before its last rejected records were stored", e);
    }
    if (!emittedFiles.allSaved()) {
      log.warn("fs_source stopped; the files whose records were not all handled are read again");
    }
  }

  private boolean awaitLastWrites(Future<?> writes) throws Exception {
    long stoppedNanos = 0;
    while (true) {
      try {
        writes.get(LAST_WRITES_POLL.toMillis(), TimeUnit.MILLISECONDS);
        return true;
      } catch (TimeoutException e) {
        if (!terminated) {
          continue;
        }
        if (stoppedNanos == 0) {
          stoppedNanos = System.nanoTime();
        }
        if (System.nanoTime() - stoppedNanos > LAST_WRITES_TIMEOUT_AT_STOP.toNanos()) {
          return false;
        }
      }
    }
  }

  @Override
  public boolean takesRejectionsOfHeldRecords() {
    return true;
  }

  /**
   * Lowers the watermark ceiling to {@code timestamp} when it is older. Files are processed oldest
   * first, so the first skip already carries the oldest unresolved timestamp, but taking the
   * minimum keeps this correct regardless of iteration order.
   */
  private static Instant holdWatermark(Instant watermarkCeiling, Instant timestamp) {
    return timestamp.isBefore(watermarkCeiling) ? timestamp : watermarkCeiling;
  }

  private static FsCheckpoint withRead(
      FsCheckpoint checkpoint, PendingFile file, Instant watermarkCeiling) {
    return checkpoint.withEmitted(file.entry().key().urn(), file.timestamp(), watermarkCeiling);
  }

  private static int bucketOf(PendingFile pending) {
    return Partitioner.virtualBucket(pending.entry().key().urn());
  }

  /** Counts one skipped file against {@code reason} and returns 1, for the caller's tally. */
  private static int countSkip(FsSourceExecutionContext executionContext, String reason) {
    executionContext.skippedFileCounter.increase(1, Map.of(METRIC_TAG_SKIP_REASON, reason));
    return 1;
  }

  /** Stops before the next file; the file being read is finished first. */
  @Override
  public boolean requestStop() {
    terminated = true;
    pause.wake();
    DlqWriter dlqWriter = runningDlqWriter;
    if (dlqWriter != null) {
      dlqWriter.stopRetrying();
    }
    return true;
  }

  @Override
  public void requestPause() {
    pause.request();
  }

  @Override
  public void requestResume() {
    pause.resume();
  }

  @Override
  public boolean isPaused() {
    return pause.isPaused();
  }

  @Override
  public void terminate() throws java.io.IOException {
    requestStop();
    super.terminate();
  }

  private static Instant timestampFromName(FileEntry fileEntry, Pattern fileNamePattern) {
    if (fileNamePattern == null) return fileEntry.lastModified();
    String name = new java.io.File(fileEntry.displayPath()).getName();
    Matcher matcher = fileNamePattern.matcher(name);
    if (!matcher.matches()) return fileEntry.lastModified();
    try {
      String timestamp = matcher.group("ts");
      return Instant.ofEpochSecond(Long.parseLong(timestamp));
    } catch (Exception exception) {
      return fileEntry.lastModified();
    }
  }
}
