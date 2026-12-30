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
package io.fleak.zephflow.lib.commands.source;

import static io.fleak.zephflow.lib.utils.MiscUtils.threadSleep;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.execution.RunObserver;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.NodeExecutionException;
import io.fleak.zephflow.lib.commands.filedecode.UnitRun;
import io.fleak.zephflow.lib.dlq.DeadLetterNotStoredException;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.dlq.DlqWriterFactory;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.io.IOException;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;

/** Created by bolei on 9/23/24 */
@Slf4j
public abstract class SimpleSourceCommand<T> extends SourceCommand implements PausableSource {
  private static final int SLEEP_INIT = 100;
  private static final int SLEEP_INC = 100;
  private static final int SLEEP_MAX = 2000;

  private final AtomicBoolean finished = new AtomicBoolean();
  // Set only by requestStop() and terminate(); finished is also set when the fetcher is exhausted.
  private final AtomicBoolean stopping = new AtomicBoolean();
  private final SourcePause pause = new SourcePause();
  private volatile DlqWriter runningDlqWriter;
  private final DeferredCommits deferredCommits = new DeferredCommits();
  // Source records by the list handed downstream, until a commit confirms or rejects their output
  private final Map<List<RecordFleakData>, T> unconfirmedInputs = new IdentityHashMap<>();

  protected SimpleSourceCommand(
      String nodeId,
      JobContext jobContext,
      ConfigParser configParser,
      ConfigValidator configValidator) {
    super(nodeId, jobContext, configParser, configValidator);
  }

  @Override
  public void execute(String callingUser, SourceEventAcceptor sourceEventAcceptor) {
    ExecutionContext context = getExecutionContext();
    //noinspection unchecked
    SourceExecutionContext<T> sourceInitializedConfig = (SourceExecutionContext<T>) context;

    RawDataConverter<T> converter = sourceInitializedConfig.converter();
    RawDataEncoder<T> encoder = sourceInitializedConfig.encoder();
    Fetcher<T> fetcher = sourceInitializedConfig.fetcher();
    Fetcher.Committer committer = fetcher.committer();

    DlqWriter dlqWriter = sourceInitializedConfig.dlqWriter();
    if (dlqWriter != null) {
      if (sourceType() == SourceType.BATCH) {
        dlqWriter.limitRetries(DlqWriter.BATCH_RUN_RETRY_LIMIT);
      } else if (committer == null) {
        dlqWriter.allowDropping();
      }
      runningDlqWriter = dlqWriter;
      if (stopping.get()) {
        dlqWriter.stopRetrying();
      }
    }
    boolean batchEmitting = converter instanceof BatchEmittingConverter<T>;
    RawDataSampler<T> rawDataSampler =
        batchEmitting ? RawDataSampler.noOp() : createRawDataSampler(encoder);
    RawDataSampler<RecordFleakData> recordSampler =
        batchEmitting
            ? createRawDataSampler(new RecordJsonEncoder(UnitRun.MAX_RECORD_ENTRY_BYTES))
            : RawDataSampler.noOp();
    try {
      rawDataSampler.open();
      recordSampler.open();
      int sleep = SLEEP_INIT;
      while (!finished.get()) {
        // Also runs while input is idle, so delivered positions do not wait for the next record
        deferredCommits.commitDelivered();
        if (pause.requested()) {
          pauseFetching(fetcher, committer, sourceEventAcceptor);
          continue;
        }
        // 1. Fetch source-specific records
        List<T> fetchedData = doFetch(fetcher);

        // Check if source is exhausted
        if (fetcher.isExhausted()) {
          finished.set(true);
          if (CollectionUtils.isEmpty(fetchedData)) {
            break;
          }
        }

        if (CollectionUtils.isEmpty(fetchedData)) {
          commitWhileIdle(committer, sourceEventAcceptor, dlqWriter, encoder);
          log.trace("No fetched data found, sleeping for {} ms", sleep);
          threadSleep(sleep);
          sleep = Math.min(sleep + SLEEP_INC, SLEEP_MAX);
          continue;
        }

        rawDataSampler.maybeSample(fetchedData);

        if (converter instanceof BatchEmittingConverter<T> batching) {
          emitEach(
              fetchedData, batching, sourceInitializedConfig, sourceEventAcceptor, recordSampler);
          continue;
        }

        // 2. Convert raw input into internal data structure
        List<ConvertedResult<T>> convertedResults =
            fetchedData.stream().map(fd -> converter.convert(fd, sourceInitializedConfig)).toList();

        CommitStrategy commitStrategy = fetcher.commitStrategy();
        processFetchedData(
            convertedResults, sourceEventAcceptor, committer, dlqWriter, encoder, commitStrategy);
      }
      if (!deferredCommits.isEmpty()) {
        // Before the sinks close, so the next run does not read again what they still hold
        deferredCommits.commitAll(sourceEventAcceptor);
      }
      // A source without commits has not waited for its dead letters yet
      flushDeadLetters(dlqWriter);
    } catch (DeliveryNotConfirmedException
        | DeadLetterNotStoredException
        | SourceFailedException e) {
      if (!stopping.get()) {
        throw e;
      }
      log.warn(
          "Source {} stopped without committing the records in hand: {}", nodeId, e.getMessage());
    } catch (Exception e) {
      log.error("Fleak Source unexpected exception", e);
    } finally {
      try {
        sourceEventAcceptor.terminate();
      } catch (Exception e) {
        log.error("failed to terminate sourceEventAcceptor", e);
      }

      try {
        terminate();
      } catch (Exception e) {
        log.error("failed to terminate source command", e);
      }

      // Last: a store that hangs can hold this up for longer than a stop has
      try {
        rawDataSampler.close();
        recordSampler.close();
      } catch (Exception e) {
        log.debug("failed to close raw data sampler", e);
      }
    }
  }

  /** Every handled record is committed by the time a fetch has been processed. */
  private void pauseFetching(
      Fetcher<T> fetcher, Fetcher.Committer committer, SourceEventAcceptor sourceEventAcceptor)
      throws Exception {
    if (committer instanceof Fetcher.PositionCommitter) {
      deferredCommits.commitAll(sourceEventAcceptor);
    } else {
      sourceEventAcceptor.beforeCommit();
    }
    try {
      fetcher.pause();
    } catch (FatalPauseException e) {
      throw e;
    } catch (Exception e) {
      // Keep running unpaused: the drain stays pending until the supervisor resumes it.
      log.error("Source {} failed to pause; it keeps running", nodeId, e);
      pause.resume();
      return;
    }
    log.info("Source {} paused", nodeId);
    if (pause.hold(finished::get)) {
      fetcher.resume();
      log.info("Source {} resumed", nodeId);
    }
  }

  private List<T> doFetch(Fetcher<T> fetcher) {
    if (!finished.get()) {
      List<T> fetchedData = fetcher.fetch();
      log.debug("fetched {} records from source", CollectionUtils.size(fetchedData));
      return fetchedData;
    }
    return List.of();
  }

  /**
   * Hands each fetched record to a {@link BatchEmittingConverter}, one at a time. A record is done
   * when {@code emit} returns, or when it throws and the record is dead-lettered (or there is no
   * DLQ); then it is acknowledged and committed (or, for a position committer, its position is
   * taken and committed once the sinks deliver it), before the next one starts. After a stop, the
   * current record is neither acknowledged nor committed and the rest are left for redelivery. A
   * failed DLQ write ends the source, as a downstream failure's does on the other path. This path
   * commits after every record, whatever the fetcher's commit strategy.
   */
  private void emitEach(
      List<T> fetchedData,
      BatchEmittingConverter<T> converter,
      SourceExecutionContext<T> context,
      SourceEventAcceptor sourceEventAcceptor,
      RawDataSampler<RecordFleakData> recordSampler) {
    Fetcher.Committer committer = context.fetcher().committer();
    AtomicReference<EmittedRejections> rejections = new AtomicReference<>();
    BatchEmittingConverter.Emitter emitter =
        new BatchEmittingConverter.Emitter() {
          @Override
          public void accept(List<RecordFleakData> batch) {
            recordSampler.maybeSample(batch);
            try {
              sourceEventAcceptor.accept(batch);
            } catch (PipelineTerminatedException e) {
              stopForTerminatedPipeline();
              throw e;
            }
            // Taken now, so the batches behind them are not held until the record is done
            rejections.get().deadLetter(takeRejectedInputsBeforeCommit(sourceEventAcceptor));
          }

          @Override
          public boolean stopped() {
            return stopping.get();
          }
        };
    for (int index = 0; index < fetchedData.size(); index++) {
      T sourceRecord = fetchedData.get(index);
      if (stopping.get()) {
        return;
      }
      rejections.set(new EmittedRejections(sourceRecord, context));
      try {
        converter.emit(sourceRecord, context, emitter);
      } catch (Exception e) {
        if (stopping.get()) {
          log.debug("conversion failed after the source was stopped", e);
          return;
        }
        log.error("failed to convert a fetched record", e);
        deadLetter(sourceRecord, context, e);
      }
      if (stopping.get()) {
        return;
      }
      converter.acknowledge(sourceRecord);
      if (committer != null) {
        commitOrDefer(
            committer,
            sourceEventAcceptor,
            context.dlqWriter(),
            () -> rejections.get().finish(sourceEventAcceptor.takeRejectedInputs()),
            index + 1);
      }
    }
  }

  /**
   * Dead-letters, as their JSON, the records of one fetched record's batches that the sinks
   * rejected after the batch was handed over. A rejected record a node made from the batch cannot
   * be traced to one of the batch's, so every record of the batch is dead-lettered then, once.
   */
  private final class EmittedRejections {
    private final T sourceRecord;
    private final SourceExecutionContext<T> context;
    // Weak, so a batch is not held in memory until the fetched record is done
    private final List<WeakReference<List<RecordFleakData>>> wholeBatches = new ArrayList<>();
    private RuntimeException failure;

    EmittedRejections(T sourceRecord, SourceExecutionContext<T> context) {
      this.sourceRecord = sourceRecord;
      this.context = context;
    }

    /** A failed DLQ write is kept for {@link #finish}: thrown here it would fail the next batch. */
    void deadLetter(List<SourceEventAcceptor.RejectedInput> rejected) {
      if (context.dlqWriter() == null || failure != null) {
        return;
      }
      try {
        for (SourceEventAcceptor.RejectedInput rejection : rejected) {
          if (rejection.input().stream().anyMatch(r -> r == rejection.written())) {
            write(rejection.written(), rejection);
          } else if (firstOfItsBatch(rejection.input())) {
            rejection.input().forEach(r -> write(r, rejection));
          }
        }
      } catch (RuntimeException e) {
        failure = e;
      }
    }

    void finish(List<SourceEventAcceptor.RejectedInput> rejected) {
      deadLetter(rejected);
      if (failure != null) {
        throw failure;
      }
      if (!rejected.isEmpty()) {
        flushDeadLetters(context.dlqWriter());
      }
    }

    private boolean firstOfItsBatch(List<RecordFleakData> batch) {
      wholeBatches.removeIf(seen -> seen.get() == null);
      if (wholeBatches.stream().anyMatch(seen -> seen.get() == batch)) {
        return false;
      }
      wholeBatches.add(new WeakReference<>(batch));
      return true;
    }

    private void write(RecordFleakData rejected, SourceEventAcceptor.RejectedInput rejection) {
      SerializedEvent fetched = context.encoder().serialize(sourceRecord);
      byte[] json = RecordJsonEncoder.encodeWithin(rejected, UnitRun.MAX_RECORD_ENTRY_BYTES);
      context
          .dlqWriter()
          .writeToDlq(
              System.currentTimeMillis(),
              json == null ? fetched : new SerializedEvent(fetched.key(), json, null),
              json == null
                  ? rejection.errorMessage() + UnitRun.RECORD_OVER_CAP
                  : rejection.errorMessage(),
              rejection.nodeId());
    }
  }

  /**
   * Takes rejections where no commit follows. Empty once the sinks are closed: the next commit, if
   * there is one, then fails.
   */
  private static List<SourceEventAcceptor.RejectedInput> takeRejectedInputsBeforeCommit(
      SourceEventAcceptor sourceEventAcceptor) {
    try {
      return sourceEventAcceptor.takeRejectedInputs();
    } catch (DeliveryNotConfirmedException e) {
      log.debug("sinks closed before their rejected records were taken", e);
      return List.of();
    }
  }

  /** Writes a record whose conversion failed to the DLQ; a failed write propagates. */
  private void deadLetter(T sourceRecord, SourceExecutionContext<T> context, Exception e) {
    DlqWriter dlqWriter = context.dlqWriter();
    if (dlqWriter == null) {
      return;
    }
    String failingNodeId = e instanceof NodeExecutionException nee ? nee.getNodeId() : nodeId;
    dlqWriter.writeToDlq(
        System.currentTimeMillis(),
        context.encoder().serialize(sourceRecord),
        ExceptionUtils.getStackTrace(e),
        failingNodeId);
  }

  private void processFetchedData(
      List<ConvertedResult<T>> convertedResults,
      SourceEventAcceptor sourceEventAcceptor,
      Fetcher.Committer committer,
      DlqWriter dlqWriter,
      RawDataEncoder<T> rawDataEncoder,
      CommitStrategy commitStrategy) {

    if (convertedResults.isEmpty()) {
      return;
    }

    commitStrategy.onBatchStart();
    int recordCount = 0;
    int handledRecords = 0;
    int committedThrough = 0;
    boolean anySucceeded = false;
    long lastCommitTime = System.currentTimeMillis();

    for (ConvertedResult<T> convertedResult : convertedResults) {
      int index = handledRecords++;
      if (runObserver != null) {
        RunObserver.observe(
            runObserver,
            active ->
                ((SourceExecutionContext<?>) getExecutionContext())
                    .fetcher()
                    .observe(index, convertedResult, active));
      }
      if (convertedResult.error() instanceof MessageDecodeException decodeFailure) {
        RunObserver.observe(runObserver, active -> active.processed(false));
        deadLetterDecodeFailure(
            convertedResult.sourceRecord(), decodeFailure, dlqWriter, rawDataEncoder);
        continue;
      }
      boolean complete = false;
      try {
        if (convertedResult.transformedData() == null) {
          throw new NodeExecutionException(
              nodeId, commandName(), convertedResult.error().getMessage(), convertedResult.error());
        }
        log.trace("Transformed data: {}", convertedResult.transformedData().size());
        sourceEventAcceptor.accept(convertedResult.transformedData());
        complete = true;
      } catch (PipelineTerminatedException e) {
        stopForTerminatedPipeline();
        // The batch ends before this record; the next run reads it again
        handledRecords = index;
        break;
      } catch (Exception e) {
        log.debug(
            "failed to process {} records",
            CollectionUtils.size(convertedResult.transformedData()),
            e);
        if (dlqWriter != null) {
          String failingNodeId =
              e instanceof NodeExecutionException nee ? nee.getNodeId() : "unknown";
          SerializedEvent raw = rawDataEncoder.serialize(convertedResult.sourceRecord());
          dlqWriter.writeToDlq(
              System.currentTimeMillis(), raw, ExceptionUtils.getStackTrace(e), failingNodeId);
        }
        continue;
      } finally {
        if (runObserver != null) {
          boolean completed = complete;
          RunObserver.observe(runObserver, active -> active.processed(completed));
        }
      }
      recordCount++;
      anySucceeded = true;
      // Kept only when a commit follows to release it
      if (dlqWriter != null
          && committer != null
          && commitStrategy.getCommitMode() != CommitStrategy.CommitMode.NONE
          && !convertedResult.transformedData().isEmpty()) {
        unconfirmedInputs.put(convertedResult.transformedData(), convertedResult.sourceRecord());
      }

      long currentTime = System.currentTimeMillis();
      long timeSinceLastCommit = currentTime - lastCommitTime;

      if (committer != null
          && commitStrategy.shouldCommitNow(recordCount, timeSinceLastCommit)
          && commitOrDefer(
              committer,
              sourceEventAcceptor,
              dlqWriter,
              () -> deadLetterRejectedInputs(sourceEventAcceptor, dlqWriter, rawDataEncoder),
              handledRecords)) {
        committedThrough = handledRecords;
        recordCount = 0;
        lastCommitTime = currentTime;
        log.debug("Committed batch of records after {} ms", timeSinceLastCommit);
      }
    }

    // Final commit for the records after the last commit, failed ones included, when any record of
    // the fetch succeeded; a fetch in which every record fails stays uncommitted.
    if (committer != null
        && anySucceeded
        && handledRecords > committedThrough
        && commitStrategy.getCommitMode() != CommitStrategy.CommitMode.NONE
        && commitOrDefer(
            committer,
            sourceEventAcceptor,
            dlqWriter,
            () -> deadLetterRejectedInputs(sourceEventAcceptor, dlqWriter, rawDataEncoder),
            handledRecords)) {
      log.debug("Final commit for batch with {} remaining records", recordCount);
    }
    if (dlqWriter != null
        && (!anySucceeded
            || committer == null
            || commitStrategy.getCommitMode() == CommitStrategy.CommitMode.NONE)) {
      // No commit takes them, so they must not pile up in the sinks. After a fetch in which every
      // record failed, their source records are already in the DLQ.
      takeRejectedInputsBeforeCommit(sourceEventAcceptor);
    }
  }

  private void commitWhileIdle(
      Fetcher.Committer committer,
      SourceEventAcceptor sourceEventAcceptor,
      DlqWriter dlqWriter,
      RawDataEncoder<T> rawDataEncoder) {
    if (committer instanceof Fetcher.PositionCommitter positions && positions.awaitsIdleCommit()) {
      commitOrDefer(
          committer,
          sourceEventAcceptor,
          dlqWriter,
          () -> deadLetterRejectedInputs(sourceEventAcceptor, dlqWriter, rawDataEncoder),
          0);
    }
  }

  private boolean commitOrDefer(
      Fetcher.Committer committer,
      SourceEventAcceptor sourceEventAcceptor,
      DlqWriter dlqWriter,
      Runnable deadLetterRejections,
      int handledRecords) {
    flushDeadLetters(dlqWriter);
    if (committer instanceof Fetcher.PositionCommitter positions) {
      DeliveryCheck delivery = sourceEventAcceptor.markDelivery();
      deadLetterRejections.run();
      deferredCommits.add(delivery, positions.positionThrough(handledRecords));
      return true;
    }
    sourceEventAcceptor.beforeCommit();
    deadLetterRejections.run();
    try {
      committer.commitThrough(handledRecords);
      return true;
    } catch (Exception e) {
      log.error("failed to commit", e);
      return false;
    }
  }

  /**
   * Dead-letters the source records whose output a sink rejected only after it was handed over,
   * which the delivery wait before this call has brought to light. A failed write propagates, so
   * the source does not commit past them.
   */
  private void deadLetterRejectedInputs(
      SourceEventAcceptor sourceEventAcceptor,
      DlqWriter dlqWriter,
      RawDataEncoder<T> rawDataEncoder) {
    if (dlqWriter == null) {
      return;
    }
    Set<T> deadLettered = Collections.newSetFromMap(new IdentityHashMap<>());
    for (SourceEventAcceptor.RejectedInput rejected : sourceEventAcceptor.takeRejectedInputs()) {
      T sourceRecord = unconfirmedInputs.get(rejected.input());
      if (sourceRecord == null) {
        // Inputs that failed during the handover are not held: they are in the DLQ already
        log.warn(
            "Node {} rejected a record of an input that had already failed: {}",
            rejected.nodeId(),
            rejected.errorMessage());
        continue;
      }
      if (deadLettered.add(sourceRecord)) {
        dlqWriter.writeToDlq(
            System.currentTimeMillis(),
            rawDataEncoder.serialize(sourceRecord),
            rejected.errorMessage(),
            rejected.nodeId());
      }
    }
    unconfirmedInputs.clear();
    if (!deadLettered.isEmpty()) {
      dlqWriter.flush();
    }
  }

  /** A position past a dead-lettered record is committed only once the dead letter is stored. */
  private static void flushDeadLetters(DlqWriter dlqWriter) {
    if (dlqWriter != null) {
      dlqWriter.flush();
    }
  }

  /**
   * Writes a message that failed to decode to the DLQ with its own text. A failed write is logged
   * and the source goes on.
   */
  private void deadLetterDecodeFailure(
      T sourceRecord,
      MessageDecodeException failure,
      DlqWriter dlqWriter,
      RawDataEncoder<T> rawDataEncoder) {
    if (dlqWriter == null) {
      return;
    }
    try {
      dlqWriter.writeToDlq(
          System.currentTimeMillis(),
          rawDataEncoder.serialize(sourceRecord),
          failure.getDlqText(),
          nodeId);
    } catch (DeadLetterNotStoredException e) {
      throw e;
    } catch (Exception e) {
      log.error(
          "failed to write a message that failed to decode to the DLQ: {}",
          failure.getMessage(),
          e);
    }
  }

  @Override
  public boolean confirmsDeliveryBeforeCommit() {
    return true;
  }

  /** Leaves the record in hand unacknowledged and uncommitted, to be read again. */
  private void stopForTerminatedPipeline() {
    log.info("Pipeline terminated; source {} stops without committing the record in hand", nodeId);
    requestStop();
  }

  /** The fetch loop exits after the batch in hand; the thread running it releases resources. */
  @Override
  public boolean requestStop() {
    stopping.set(true);
    finished.set(true);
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
  public void terminate() throws IOException {
    requestStop();
    super.terminate();
  }

  <E> RawDataSampler<E> createRawDataSampler(RawDataEncoder<E> encoder) {
    JobContext.DlqConfig dlqConfig = jobContext.getDlqConfig();
    if (dlqConfig == null
        || Boolean.TRUE.equals(
            jobContext.getOtherProperties().get(JobContext.FLAG_SKIP_RAW_DATA_SAMPLING))) {
      return RawDataSampler.noOp();
    }
    long sampleIntervalMs = getSampleIntervalMs(dlqConfig);
    String keyPrefix = (String) jobContext.getOtherProperties().get(JobContext.DATA_KEY_PREFIX);
    return new RawDataSampler<>(
        encoder,
        createSampleWriter(dlqConfig, keyPrefix),
        nodeId,
        sampleIntervalMs,
        RawDataSampler.SAMPLES_PER_INTERVAL,
        RawDataSampler.THREAD_LOCAL_RANDOM);
  }

  DlqWriter createSampleWriter(JobContext.DlqConfig dlqConfig, String keyPrefix) {
    return DlqWriterFactory.createSampleWriter(dlqConfig, keyPrefix);
  }

  private static long getSampleIntervalMs(JobContext.DlqConfig dlqConfig) {
    if (dlqConfig instanceof JobContext.S3DlqConfig s3) {
      return s3.getRawDataSampleIntervalMs();
    }
    if (dlqConfig instanceof JobContext.GcsDlqConfig gcs) {
      return gcs.getRawDataSampleIntervalMs();
    }
    return 60_000L;
  }
}
