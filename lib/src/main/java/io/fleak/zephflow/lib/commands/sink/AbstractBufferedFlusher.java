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
package io.fleak.zephflow.lib.commands.sink;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import io.fleak.zephflow.api.CommitBarrierSink.RejectedWrite;
import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.DeliveryNotConfirmedException;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.execution.EffectOutcome;
import io.fleak.zephflow.api.execution.ExecutionHooks;
import io.fleak.zephflow.api.execution.ExecutionStoppedException;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.TerminationBound.TerminationDeadlineException;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.utils.BufferedWriter;
import java.io.InterruptedIOException;
import java.nio.channels.ClosedByInterruptException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.lang3.tuple.Pair;

/**
 * Base class for buffered sink flushers that provides common functionality for buffer management,
 * record-level recovery, and retry logic.
 *
 * <p>This class implements the Template Method pattern where {@link #flush} is the template method
 * that orchestrates buffering and flushing, and subclasses provide the actual write logic via
 * {@link #doFlush}.
 *
 * @param <T> The type of prepared data (e.g., Map&lt;String, Object&gt;)
 */
@Slf4j
public abstract class AbstractBufferedFlusher<T> implements SimpleSinkCommand.Flusher<T> {

  protected static final int MAX_WRITE_RETRIES = 3;
  protected static final long INITIAL_RETRY_DELAY_MS = 1000;
  protected static final long MAX_RETRY_DELAY_MS = 30_000;

  protected final DlqWriter dlqWriter;
  protected final String nodeId;
  protected final boolean testMode;
  protected final io.fleak.zephflow.api.execution.ExecutionHooks boundedHooks;
  protected final FleakCounter sinkOutputCounter;
  protected final FleakCounter outputSizeCounter;
  protected final FleakCounter sinkErrorCounter;

  private BufferedWriter<Pair<RecordFleakData, T>> bufferedWriter;
  private final DeliveryTracker<Pair<RecordFleakData, T>> deliveryTracker = new DeliveryTracker<>();
  private final Queue<RejectedWrite> rejectedWrites = new ConcurrentLinkedQueue<>();
  // Of a source that commits, these are read again, so only takeLastRejectedWrites returns them
  private final Queue<RejectedWrite> rejectedWhileGivingUp = new ConcurrentLinkedQueue<>();
  private final AtomicLong lostToTheDestination = new AtomicLong();
  private volatile List<RecordFleakData> writeInput;
  private volatile boolean reportsRejectedWrites;
  private volatile SinkStoreForward storeForward = SinkStoreForward.noop();
  private volatile DestinationFailureClassifier destinationFailureClassifier;
  private volatile boolean closing;
  private final CountDownLatch closingSignal = new CountDownLatch(1);
  private final TerminationBound terminationBound = new TerminationBound();
  private volatile FleakCounter writeFailureCounter;
  // flushNow replays records a store already holds, so that store's loop owns the retrying
  private final ThreadLocal<Boolean> replaying = ThreadLocal.withInitial(() -> false);

  protected AbstractBufferedFlusher(
      DlqWriter dlqWriter,
      JobContext jobContext,
      String nodeId,
      FleakCounter sinkOutputCounter,
      FleakCounter outputSizeCounter,
      FleakCounter sinkErrorCounter) {
    this.dlqWriter = dlqWriter;
    this.nodeId = nodeId;
    this.sinkOutputCounter = sinkOutputCounter;
    this.outputSizeCounter = outputSizeCounter;
    this.sinkErrorCounter = sinkErrorCounter;
    this.boundedHooks = jobContext == null ? null : jobContext.getExecutionHooks();
    this.testMode =
        jobContext != null
            && Boolean.TRUE.equals(jobContext.getOtherProperties().get(JobContext.FLAG_TEST_MODE));
    // BufferedWriter will be initialized lazily on first use to allow subclass to set batchSize
  }

  /**
   * Keeps records whose send fails because of the destination in {@code store} instead of dropping
   * them. Pass {@link SinkStoreForward#noop()} to only classify failures. Call before first use.
   */
  public final void enableStoreForward(
      SinkStoreForward store, DestinationFailureClassifier classifier) {
    this.storeForward = store;
    this.destinationFailureClassifier = classifier;
  }

  /**
   * Tells the failures of {@link #flushNow} that keep the replayed records in the store from those
   * that give them up. Without one the store gives a chunk up after its own retries. Override it to
   * classify replays only: {@link #enableStoreForward} also makes direct writes retry until they
   * are delivered.
   */
  protected DestinationFailureClassifier replayFailureClassifier() {
    return destinationFailureClassifier;
  }

  /** Whether this thread runs {@link #flushNow}. */
  protected final boolean isReplaying() {
    return replaying.get();
  }

  protected final boolean isSyncMode() {
    return testMode || boundedHooks != null;
  }

  private synchronized void ensureBufferedWriterInitialized() {
    if (bufferedWriter == null) {
      bufferedWriter =
          new BufferedWriter<>(
              getBatchSize(),
              0, // No timer for lazy initialization; timer is started in initialize()
              this::handleScheduledFlushCallback,
              getSchedulerThreadName(),
              isSyncMode());
    }
  }

  // ===== ABSTRACT METHODS (Subclasses must implement) =====

  /**
   * Returns the batch size threshold for triggering a flush.
   *
   * @return the batch size
   */
  protected abstract int getBatchSize();

  /**
   * Performs the actual write operation for a batch of records. Called outside buffer lock but
   * inside write lock (if beforeWrite/afterWrite acquire one).
   *
   * @param batch The batch to write (includes original records for error reporting)
   * @return The flush result
   * @throws Exception if write fails
   */
  protected abstract SimpleSinkCommand.FlushResult doFlush(List<Pair<RecordFleakData, T>> batch)
      throws Exception;

  /**
   * Validates if a record can be written.
   *
   * @param record The record to validate
   */
  protected abstract void ensureCanWriteRecord(T record) throws Exception;

  // ===== HOOK METHODS (Subclasses can override) =====

  /** Called before flush processing. Override to add state checks (e.g., initialized, closed). */
  protected void beforeFlush() {}

  /** Called before actual write operation. Override to acquire additional locks. */
  protected void beforeWrite() {}

  /** Called after write operation completes (success or failure). Override to release locks. */
  protected void afterWrite() {}

  /**
   * Reports success metrics after flush.
   *
   * @param result The flush result
   * @param metricTags Tags for metrics
   */
  protected final void reportMetrics(
      SimpleSinkCommand.FlushResult result, Map<String, String> metricTags) {
    sinkOutputCounter.increase(result.successCount(), metricTags);
    outputSizeCounter.increase(result.flushedDataSize(), metricTags);
  }

  /**
   * Reports error metrics (for scheduled/close flushes where SimpleSinkCommand isn't involved).
   *
   * @param errorCount Number of records lost
   * @param errorSample Why they were lost, kept as the run summary's example; may be null
   * @param metricTags Tags for metrics
   */
  protected final void reportErrorMetrics(
      int errorCount, String errorSample, Map<String, String> metricTags) {
    sinkErrorCounter.increase(errorCount, metricTags);
    sinkErrorCounter.recordErrorSample(errorSample);
  }

  /**
   * Counts and logs the failed records of an out-of-band flush. Those with a known input are
   * reported by {@link #takeRejectedWrites}; the others are lost.
   *
   * @param result The flush result
   */
  protected final void handleOutOfBandFlushErrors(SimpleSinkCommand.FlushResult result) {
    List<ErrorOutput> errors = result.errorOutputList();
    if (errors.isEmpty()) {
      return;
    }
    reportErrorMetrics(errors.size(), errors.getFirst().errorMessage(), Map.of());
    handleScheduledFlushErrors(errors);
  }

  /**
   * Returns the flush interval in milliseconds. Override to enable timer-based flushing. Return 0
   * or negative to disable.
   */
  protected long getFlushIntervalMs() {
    return 0;
  }

  /** Returns the thread name for the flush scheduler. Override to customize. */
  protected String getSchedulerThreadName() {
    return "BufferedFlusher-Flush";
  }

  // ===== LIFECYCLE =====

  /**
   * Initializes the flusher, including starting the timer-based flush scheduler if configured.
   * Subclasses should call super.initialize() at the end of their own initialization.
   */
  public void initialize() {
    // Create BufferedWriter with timer support
    this.bufferedWriter =
        new BufferedWriter<>(
            getBatchSize(),
            getFlushIntervalMs(),
            this::handleScheduledFlushCallback,
            getSchedulerThreadName(),
            isSyncMode());
    bufferedWriter.start();
  }

  private void handleScheduledFlushCallback(List<Pair<RecordFleakData, T>> batch) {
    executeScheduledFlushInternal(batch);
  }

  private void executeScheduledFlushInternal(List<Pair<RecordFleakData, T>> batch) {
    try {
      handleOutOfBandFlushErrors(executeFlushOutOfBand(batch, Map.of()));
    } catch (Exception e) {
      log.error("Error during scheduled flush", e);
      String message = describeFailure(e);
      reportErrorMetrics(batch.size(), message, Map.of());
      handleScheduledFlushErrors(batch, message);
    }
  }

  /**
   * Executes a scheduled flush manually. Used for testing. This method flushes the current buffer
   * using the scheduled flush logic.
   */
  @VisibleForTesting
  public void executeScheduledFlush() {
    ensureBufferedWriterInitialized();
    List<Pair<RecordFleakData, T>> batch = bufferedWriter.flushAndGet();
    if (!batch.isEmpty()) {
      executeScheduledFlushInternal(batch);
    }
  }

  @Override
  public final void prepareForTermination(Instant deadline) {
    terminationBound.startTermination(deadline);
    startClosing();
  }

  /** Stops retrying, and wakes a send waiting to retry so it gives up now. */
  private void startClosing() {
    closing = true;
    closingSignal.countDown();
  }

  /** Stops the timer-based flush scheduler. Call from subclass close(). */
  protected final synchronized void stopFlushTimer() {
    startClosing();
    if (bufferedWriter != null) {
      bufferedWriter.close();
    }
  }

  // ===== TEMPLATE METHOD =====

  /**
   * Template method that handles buffering and triggers flush when batch size is reached. This is
   * the main entry point called by SimpleSinkCommand.
   *
   * @param preparedInputEvents The events to buffer/flush
   * @param metricTags Tags for metrics reporting
   * @return FlushResult with success count, size, and errors
   * @throws Exception if flush fails completely
   */
  @Override
  public final SimpleSinkCommand.FlushResult flush(
      SimpleSinkCommand.PreparedInputEvents<T> preparedInputEvents, Map<String, String> metricTags)
      throws Exception {

    beforeFlush();

    if (preparedInputEvents.preparedList().isEmpty()) {
      return new SimpleSinkCommand.FlushResult(0, 0, List.of());
    }

    // Ensure BufferedWriter is initialized (lazy initialization for tests that don't call init)
    ensureBufferedWriterInitialized();

    // Tracked before buffering, so a commit barrier never sees a buffered record as delivered
    deliveryTracker.accepted(preparedInputEvents.rawAndPreparedList(), writeInput);
    // Add to buffer without auto-flush (we control when to flush)
    bufferedWriter.write(preparedInputEvents.rawAndPreparedList(), false);

    log.debug(
        "Added {} records to buffer. Buffer: {} / {}",
        preparedInputEvents.rawAndPreparedList().size(),
        bufferedWriter.getBufferSize(),
        getBatchSize());

    // Check if we should flush (sync mode or batch size reached)
    if (bufferedWriter.shouldFlush()) {
      log.info(
          "Triggering flush: syncMode={}, bufferSize={}, batchSize={}",
          isSyncMode(),
          bufferedWriter.getBufferSize(),
          getBatchSize());
      List<Pair<RecordFleakData, T>> snapshot = bufferedWriter.flushAndGet();
      if (!snapshot.isEmpty()) {
        return executeFlush(snapshot, metricTags);
      }
    }

    return new SimpleSinkCommand.FlushResult(0, 0, List.of());
  }

  @Override
  public final SimpleSinkCommand.FlushResult flushNow(
      SimpleSinkCommand.PreparedInputEvents<T> events, Map<String, String> metricTags)
      throws Exception {
    beforeFlush();
    int successCount = 0;
    long flushedDataSize = 0;
    List<ErrorOutput> errors = new ArrayList<>();
    replaying.set(true);
    try {
      for (List<Pair<RecordFleakData, T>> slice :
          Lists.partition(events.rawAndPreparedList(), getBatchSize())) {
        SimpleSinkCommand.FlushResult result;
        beforeWrite();
        try {
          result = sendWithRetry(slice);
        } catch (Exception e) {
          if (keepsForReplay(e)) {
            throw e;
          }
          result = failedBatch(slice, e);
        } finally {
          afterWrite();
        }
        successCount += result.successCount();
        flushedDataSize += result.flushedDataSize();
        errors.addAll(result.errorOutputList());
      }
    } finally {
      replaying.remove();
    }
    return new SimpleSinkCommand.FlushResult(successCount, flushedDataSize, errors);
  }

  /**
   * Whether a failure of {@link #flushNow} must leave the replayed records in the store: a
   * destination problem, a full local disk, a shutdown interrupt, or a failure the subclass retries
   * on replay. Only failures {@link #flushNow} throws get here: records it returns as failed are
   * given up, so a subclass returns only those refused for their content.
   */
  public final boolean keepsForReplay(Throwable failure) {
    return isDestinationFailure(failure, replayFailureClassifier())
        || isStorageFailure(failure)
        || isInterrupt(failure)
        || failure instanceof TerminationDeadlineException
        || retryOnReplay(failure);
  }

  /** Failures that are not destination problems but must not drop replayed records. */
  protected boolean retryOnReplay(Throwable failure) {
    return false;
  }

  private static boolean isInterrupt(Throwable failure) {
    if (Thread.currentThread().isInterrupted()) {
      return true;
    }
    Throwable current = failure;
    for (int depth = 0; current != null && depth < 32; depth++) {
      if (current instanceof InterruptedException
          || current instanceof ClosedByInterruptException
          || current instanceof InterruptedIOException) {
        return true;
      }
      current = current.getCause() == current ? null : current.getCause();
    }
    return false;
  }

  @Override
  public final void moveBufferedToStore() {
    if (!storesFailures()) {
      return;
    }
    List<Pair<RecordFleakData, T>> pending = swapBufferIfNotEmpty();
    if (pending.isEmpty()) {
      return;
    }
    handleOutOfBandFlushErrors(settling(pending, null, () -> storeBatch(pending, List.of())));
  }

  @Override
  public final DeliveryCheck markDelivery() {
    long mark = deliveryTracker.mark();
    if (deliveryTracker.isDeliveredThrough(mark)) {
      return DeliveryCheck.DELIVERED;
    }
    return new DeliveryCheck() {
      @Override
      public boolean isDelivered() {
        return deliveryTracker.isDeliveredThrough(mark);
      }

      @Override
      public void awaitDelivered() throws InterruptedException {
        List<Pair<RecordFleakData, T>> held = swapBufferIfNotEmpty();
        if (!held.isEmpty()) {
          executeScheduledFlushInternal(held);
        }
        if (!deliveryTracker.awaitDeliveredThrough(mark)) {
          throw new DeliveryNotConfirmedException(
              nodeId, new IllegalStateException("A write was given up on at termination or close"));
        }
      }
    };
  }

  @Override
  public final void attributeWritesTo(List<RecordFleakData> input) {
    writeInput = input;
    if (input != null) {
      reportsRejectedWrites = true;
    }
  }

  @Override
  public final List<RejectedWrite> takeRejectedWrites() {
    return drain(rejectedWrites);
  }

  @Override
  public final List<RejectedWrite> takeLastRejectedWrites() {
    List<RejectedWrite> taken = drain(rejectedWrites);
    taken.addAll(drain(rejectedWhileGivingUp));
    return taken;
  }

  private static List<RejectedWrite> drain(Queue<RejectedWrite> writes) {
    List<RejectedWrite> taken = new ArrayList<>();
    RejectedWrite write;
    while ((write = writes.poll()) != null) {
      taken.add(write);
    }
    return taken;
  }

  @Override
  public final int undeliveredRecords() {
    return deliveryTracker.undeliveredRecords();
  }

  @Override
  public final long undeliveredWrites() {
    return deliveryTracker.neverDelivered()
        + rejectedWrites.size()
        + rejectedWhileGivingUp.size()
        + lostToTheDestination.get();
  }

  public final SinkStoreForward.ReplayTarget replayTarget(
      SimpleSinkCommand.SinkMessagePreProcessor<T> preprocessor,
      FleakCounter sinkOutputCounter,
      FleakCounter outputSizeCounter,
      FleakCounter sinkErrorCounter,
      FleakCounter errorCounter) {
    return records ->
        SimpleSinkCommand.replay(
            records,
            this,
            preprocessor,
            errorCounter,
            sinkOutputCounter,
            outputSizeCounter,
            sinkErrorCounter);
  }

  @Override
  public final SimpleSinkCommand.FlushResult flushBounded(
      SimpleSinkCommand.PreparedInputEvents<T> events,
      Map<String, String> tags,
      io.fleak.zephflow.api.execution.ExecutionHooks hooks)
      throws Exception {
    SimpleSinkCommand.requireBoundedWriteAllowed(events.preparedList().size(), hooks);
    beforeFlush();
    if (events.preparedList().isEmpty()) return new SimpleSinkCommand.FlushResult(0, 0, List.of());
    beforeWrite();
    try {
      if (events.preparedList().size() <= getBatchSize()) {
        return doFlush(events.rawAndPreparedList());
      }
      return flushBoundedSlices(events.rawAndPreparedList(), hooks);
    } finally {
      afterWrite();
    }
  }

  private SimpleSinkCommand.FlushResult flushBoundedSlices(
      List<Pair<RecordFleakData, T>> records, ExecutionHooks hooks) throws Exception {
    SimpleSinkCommand.FlushResult completed = null;
    for (int offset = 0; offset < records.size(); ) {
      int end = offset + Math.min(getBatchSize(), records.size() - offset);
      List<Pair<RecordFleakData, T>> slice = records.subList(offset, end);
      try {
        SimpleSinkCommand.requireBoundedWriteAllowed(records.size() - offset, hooks);
      } catch (BoundedFlushException stopped) {
        throw new BoundedFlushException(
            mergeBoundedResults(completed, stopped.result(), records.size() - offset),
            stopped.getCause());
      }
      SimpleSinkCommand.FlushResult result;
      try {
        result = doFlush(slice);
      } catch (BoundedFlushException partial) {
        throw failedBoundedSlice(
            completed, partial.result(), slice.size(), records.size() - end, partial.getCause());
      } catch (ExecutionStoppedException stopped) {
        throw failedBoundedSlice(
            completed,
            new SimpleSinkCommand.FlushResult(0, 0, List.of(), EffectOutcome.unknown(slice.size())),
            slice.size(),
            records.size() - end,
            stopped);
      } catch (Exception failure) {
        throw failedBoundedSlice(
            completed,
            new SimpleSinkCommand.FlushResult(
                0,
                0,
                slice.stream()
                    .map(record -> new ErrorOutput(record.getLeft(), describeFailure(failure)))
                    .toList(),
                EffectOutcome.unknown(slice.size())),
            slice.size(),
            records.size() - end,
            failure);
      }
      completed = mergeBoundedResults(completed, result, slice.size());
      offset = end;
    }
    return completed;
  }

  private static BoundedFlushException failedBoundedSlice(
      SimpleSinkCommand.FlushResult completed,
      SimpleSinkCommand.FlushResult partial,
      int attemptedRecords,
      int remainingRecords,
      Throwable cause) {
    SimpleSinkCommand.FlushResult result =
        mergeBoundedResults(completed, partial, attemptedRecords);
    if (remainingRecords > 0) {
      result =
          mergeBoundedResults(
              result,
              new SimpleSinkCommand.FlushResult(
                  0, 0, List.of(), EffectOutcome.counted(0, 0, 0, 0, remainingRecords, "none")),
              0);
    }
    return new BoundedFlushException(result, cause);
  }

  private static SimpleSinkCommand.FlushResult mergeBoundedResults(
      SimpleSinkCommand.FlushResult completed,
      SimpleSinkCommand.FlushResult current,
      int currentRecords) {
    EffectOutcome currentOutcome = current.boundedOutcome(currentRecords);
    if (completed == null) {
      return new SimpleSinkCommand.FlushResult(
          current.successCount(),
          current.flushedDataSize(),
          current.errorOutputList(),
          currentOutcome);
    }
    List<ErrorOutput> errors = new ArrayList<>(completed.errorOutputList());
    errors.addAll(current.errorOutputList());
    return new SimpleSinkCommand.FlushResult(
        completed.successCount() + current.successCount(),
        completed.flushedDataSize() + current.flushedDataSize(),
        errors,
        completed.effectOutcome().merge(currentOutcome));
  }

  @Override
  public void abort() throws java.io.IOException {
    startClosing();
    discardPendingRecords();
    close();
  }

  protected final void discardPendingRecords() {
    if (bufferedWriter != null) bufferedWriter.abort();
  }

  /**
   * Executes a flush with proper lock handling, for flushes triggered from {@link #flush}. Does
   * <b>not</b> call {@link #reportMetrics}: the returned {@link SimpleSinkCommand.FlushResult}
   * travels back to {@link SimpleSinkCommand#writeToSink}, which already counts it. Reporting here
   * too would double-count both {@code sink_output_count} and {@code output_event_size}.
   *
   * @param batch The batch to flush
   * @param metricTags Tags for metrics
   * @return The flush result
   */
  protected final SimpleSinkCommand.FlushResult executeFlush(
      List<Pair<RecordFleakData, T>> batch, Map<String, String> metricTags) {
    return executeFlush(batch, writeInput);
  }

  private SimpleSinkCommand.FlushResult executeFlush(
      List<Pair<RecordFleakData, T>> batch, List<RecordFleakData> callersInput) {
    if (batch.isEmpty()) {
      return new SimpleSinkCommand.FlushResult(0, 0, List.of());
    }
    return settling(batch, callersInput, () -> writeOrStore(batch));
  }

  private SimpleSinkCommand.FlushResult settling(
      List<Pair<RecordFleakData, T>> batch,
      List<RecordFleakData> callersInput,
      Supplier<SimpleSinkCommand.FlushResult> write) {
    SimpleSinkCommand.FlushResult result;
    try {
      result = write.get();
    } catch (Throwable failure) {
      settleDelivery(batch, callersInput, failedBatch(batch, failure));
      throw failure;
    }
    settleDelivery(batch, callersInput, result);
    return result;
  }

  /**
   * A batch with failures once the flusher stops retrying, at termination or close, was given up
   * on, not processed: it is never delivered in full, so a source that commits reads it again.
   */
  private void settleDelivery(
      List<Pair<RecordFleakData, T>> batch,
      List<RecordFleakData> callersInput,
      SimpleSinkCommand.FlushResult result) {
    List<ErrorOutput> errors = result.errorOutputList();
    if (!errors.isEmpty()) {
      if (givesUp()) {
        List<ErrorOutput> rejections =
            errors.stream().filter(error -> !error.destinationFailure()).toList();
        keepRejectedWrites(batch, callersInput, rejections, rejectedWhileGivingUp);
        deliveryTracker.undeliverable(batch, errors.size() - rejections.size());
        return;
      }
      // Before the batch counts as delivered, which lets the source commit past its records
      keepRejectedWrites(batch, callersInput, errors, rejectedWrites);
    }
    deliveryTracker.finished(batch);
  }

  private boolean givesUp() {
    return closing || terminationBound.terminationStarted();
  }

  /**
   * Failures of {@code callersInput} are left out: the write in progress returns those itself. No
   * source hears about a record without an input, so one the destination did not take is counted.
   */
  private void keepRejectedWrites(
      List<Pair<RecordFleakData, T>> batch,
      List<RecordFleakData> callersInput,
      List<ErrorOutput> errors,
      Queue<RejectedWrite> kept) {
    Map<RecordFleakData, ErrorOutput> errorByRecord = new IdentityHashMap<>();
    errors.forEach(error -> errorByRecord.put(error.inputEvent(), error));
    for (Pair<RecordFleakData, T> pair : batch) {
      ErrorOutput error = errorByRecord.get(pair.getLeft());
      if (error == null) {
        continue;
      }
      List<RecordFleakData> input = deliveryTracker.inputOf(pair);
      if (input == null) {
        if (error.destinationFailure()) {
          lostToTheDestination.incrementAndGet();
        }
      } else if (input != callersInput) {
        kept.add(new RejectedWrite(input, pair.getLeft(), error.errorMessage()));
      }
    }
  }

  private SimpleSinkCommand.FlushResult writeOrStore(List<Pair<RecordFleakData, T>> batch) {
    if (storesFailures() && storeForward.isBuffering()) {
      return storeBatch(batch, List.of());
    }
    log.info("Flushing {} records", batch.size());
    beforeWrite();
    try {
      return doFlushWithRecovery(batch);
    } finally {
      afterWrite();
    }
  }

  /**
   * Executes a flush whose result never reaches {@link SimpleSinkCommand} — timer-driven and
   * close-time flushes. Because nothing downstream will count the result, this is the only place
   * those flushes can be reported, so it calls {@link #reportMetrics}. Subclasses that buffer must
   * use this (not {@link #executeFlush}) from their own close path, or the final partial batch is
   * written but never counted.
   *
   * @param batch The batch to flush
   * @param metricTags Tags for metrics
   * @return The flush result
   */
  protected final SimpleSinkCommand.FlushResult executeFlushOutOfBand(
      List<Pair<RecordFleakData, T>> batch, Map<String, String> metricTags) {
    SimpleSinkCommand.FlushResult result = executeFlush(batch, (List<RecordFleakData>) null);
    reportMetrics(result, metricTags);
    return result;
  }

  /**
   * Swaps buffer and returns snapshot if not empty. Use for close-time flushing.
   *
   * @return The buffer snapshot, or empty list if buffer is empty
   */
  protected final List<Pair<RecordFleakData, T>> swapBufferIfNotEmpty() {
    synchronized (this) {
      if (bufferedWriter == null) {
        return List.of();
      }
    }
    return bufferedWriter.flushAndGet();
  }

  /**
   * Returns the current buffer size. Useful for testing.
   *
   * @return The number of items in the buffer
   */
  @VisibleForTesting
  protected final int getBufferSize() {
    synchronized (this) {
      if (bufferedWriter == null) {
        return 0;
      }
    }
    return bufferedWriter.getBufferSize();
  }

  // ===== RECOVERY LOGIC =====

  /**
   * The exception's own message for logs, falling back to the cause's message or the class name.
   * Users see {@link #describeFailure} instead, which never carries a client's text.
   */
  static String getExceptionMessage(Throwable e) {
    if (e instanceof TempFileWriteException tempFile && tempFile.storageFailure().isPresent()) {
      return e.getMessage() + ": " + ExceptionUtils.getMessage(tempFile.storageFailure().get());
    }
    if (e.getMessage() != null) {
      return e.getMessage();
    }
    if (e.getCause() != null && e.getCause().getMessage() != null) {
      return e.getCause().getMessage();
    }
    return e.getClass().getSimpleName();
  }

  /**
   * Attempts to flush with recovery. First tries direct flush; if that fails, filters out bad
   * records and flushes the good ones. Subclasses can override for custom recovery logic.
   *
   * @param batch The batch to flush
   * @return The flush result
   */
  protected SimpleSinkCommand.FlushResult doFlushWithRecovery(
      List<Pair<RecordFleakData, T>> batch) {
    try {
      return sendWithRetry(batch);
    } catch (Exception e) {
      return storeOnDestinationFailure(batch, e)
          .orElseGet(
              () -> {
                log.warn("Batch write failed, entering recovery mode: {}", getExceptionMessage(e));
                return filterAndFlush(batch);
              });
    }
  }

  protected final Optional<SimpleSinkCommand.FlushResult> storeOnDestinationFailure(
      List<Pair<RecordFleakData, T>> batch, Exception failure) {
    if (!storesFailures()
        || failure instanceof TerminationDeadlineException
        || !isDestinationFailure(failure)) {
      return Optional.empty();
    }
    log.warn(
        "Sink {} cannot reach its destination; storing {} records locally: {}",
        nodeId,
        batch.size(),
        getExceptionMessage(failure));
    List<ErrorOutput> recordErrors =
        failure instanceof DestinationFailureException destinationFailure
            ? destinationFailure.getRecordErrors()
            : List.of();
    return Optional.of(storeBatch(batch, recordErrors));
  }

  /** Whether a destination failure of a flush goes to the store instead of failing the records. */
  protected final boolean storesFailuresOnDestinationFailure() {
    return storesFailures();
  }

  private boolean storesFailures() {
    return boundedHooks == null && storeForward != SinkStoreForward.noop();
  }

  private boolean isDestinationFailure(Throwable failure) {
    return isDestinationFailure(failure, destinationFailureClassifier);
  }

  private static boolean isDestinationFailure(
      Throwable failure, DestinationFailureClassifier classifier) {
    return failure instanceof DestinationFailureException
        || classifier == null
        || classifier.isDestinationFailure(failure);
  }

  protected final SimpleSinkCommand.FlushResult storeBatch(
      List<Pair<RecordFleakData, T>> batch, List<ErrorOutput> recordErrors) {
    List<RecordFleakData> raws;
    if (recordErrors.isEmpty()) {
      raws = batch.stream().map(Pair::getLeft).toList();
    } else {
      Set<RecordFleakData> rejected =
          recordErrors.stream().map(ErrorOutput::inputEvent).collect(Collectors.toSet());
      raws = batch.stream().map(Pair::getLeft).filter(raw -> !rejected.contains(raw)).toList();
    }
    int stored = storeForward.offer(raws);
    List<ErrorOutput> errors = new ArrayList<>(recordErrors);
    for (int i = stored; i < raws.size(); i++) {
      errors.add(ErrorOutput.undelivered(raws.get(i), SimpleSinkCommand.STORE_FORWARD_FULL_MSG));
    }
    return new SimpleSinkCommand.FlushResult(0, 0, errors);
  }

  /**
   * Sends a batch with {@link #doFlushWithRetry}, ended at the termination deadline once
   * termination starts. A batch cut short is not stored locally: it fails, so the source reads it
   * again.
   */
  protected final SimpleSinkCommand.FlushResult sendWithRetry(List<Pair<RecordFleakData, T>> batch)
      throws Exception {
    return boundedByTermination(() -> doFlushWithRetry(batch));
  }

  /**
   * Runs a write to the destination, ended at the termination deadline once termination starts, for
   * subclasses that send without {@link #sendWithRetry}. A write cut short fails with {@link
   * TerminationDeadlineException}.
   */
  protected final <R> R boundedByTermination(Callable<R> write) throws Exception {
    boolean replay = replaying.get();
    return terminationBound.write(
        () -> {
          replaying.set(replay);
          try {
            return write.call();
          } finally {
            replaying.remove();
          }
        });
  }

  /**
   * Flushes data with retry logic using exponential backoff.
   *
   * @param batch The batch to flush
   * @return The flush result
   * @throws Exception if all retries are exhausted
   */
  protected SimpleSinkCommand.FlushResult doFlushWithRetry(List<Pair<RecordFleakData, T>> batch)
      throws Exception {
    if (boundedHooks != null) {
      boundedHooks.control().checkpoint();
      return doFlush(batch);
    }
    int attempt = 0;
    while (true) {
      attempt++;
      try {
        return doFlush(batch);
      } catch (Exception e) {
        countFailedAttempt(e);
        if (!shouldRetry(attempt, e)) {
          throw e;
        }
        awaitRetry(attempt, e);
      }
    }
  }

  /**
   * Whether a send that failed on {@code attempt} is tried again. A streaming flush that fails
   * because the destination is down, with no local store to keep the records, retries until it is
   * delivered: the pipeline waits and the data stays at the source instead of being dropped. So
   * does one the local disk refused, with a store too, since the store is on a disk as well.
   * Everything else gets {@link #MAX_WRITE_RETRIES}.
   */
  protected final boolean shouldRetry(int attempt, Throwable failure) {
    if (closing || isInterrupt(failure)) {
      return false;
    }
    return retriesUntilDelivered(failure) || attempt < MAX_WRITE_RETRIES;
  }

  /**
   * Whether a send that failed with {@code failure} is tried again until it is delivered, for
   * subclasses with their own retry loop. False once closing or interrupted.
   */
  protected final boolean keepsRetryingUntilDelivered(Throwable failure) {
    return !closing && !isInterrupt(failure) && retriesUntilDelivered(failure);
  }

  private boolean retriesUntilDelivered(Throwable failure) {
    if (boundedHooks != null || testMode || replaying.get()) {
      return false;
    }
    if (failure instanceof TempFileWriteException) {
      return isStorageFailure(failure);
    }
    DestinationFailureClassifier classifier = destinationFailureClassifier;
    return !storesFailures() && classifier != null && classifier.isDestinationFailure(failure);
  }

  private static boolean isStorageFailure(Throwable failure) {
    return failure instanceof TempFileWriteException tempFile
        && tempFile.storageFailure().isPresent();
  }

  /** Writes a batch's temporary files, trying again for as long as the disk refuses them. */
  protected final <R> R writeTempFilesWithRetry(Callable<R> write) throws Exception {
    for (int attempt = 1; ; attempt++) {
      try {
        return write.call();
      } catch (TempFileWriteException failure) {
        countFailedAttempt(failure);
        if (!keepsRetryingUntilDelivered(failure)) {
          throw failure;
        }
        awaitRetry(attempt, failure);
      }
    }
  }

  /** Backoff before the next attempt: doubles from one second and caps at thirty. */
  protected long retryDelayMillis(int attempt) {
    return Math.min(INITIAL_RETRY_DELAY_MS << Math.min(attempt - 1, 20), MAX_RETRY_DELAY_MS);
  }

  public final void countWriteFailuresOn(FleakCounter counter) {
    this.writeFailureCounter = counter;
  }

  protected final void countFailedAttempt(Throwable failure) {
    FleakCounter writeFailures = writeFailureCounter;
    if (writeFailures == null
        || boundedHooks != null
        || isInterrupt(failure)
        || !(failure instanceof TempFileWriteException
            ? isStorageFailure(failure)
            : isDestinationFailure(failure))) {
      return;
    }
    writeFailures.increase(1, Map.of());
  }

  /**
   * Logs the failed attempt and waits the backoff. Rethrows {@code failure} when the flusher starts
   * closing during the wait, or with the interrupt flag set when the wait is interrupted.
   */
  protected final <E extends Exception> void awaitRetry(int attempt, E failure) throws E {
    long delayMs = retryDelayMillis(attempt);
    log.warn(
        "Sink {} send failed (attempt {}), retrying in {} ms: {}",
        nodeId,
        attempt,
        delayMs,
        getExceptionMessage(failure));
    boolean closingStarted;
    try {
      closingStarted = closingSignal.await(delayMs, TimeUnit.MILLISECONDS);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw failure;
    }
    if (closingStarted) {
      throw failure;
    }
  }

  /**
   * Filters out bad records and flushes the good ones.
   *
   * @param batch The batch to filter and flush
   * @return The flush result including errors for bad records
   */
  protected SimpleSinkCommand.FlushResult filterAndFlush(List<Pair<RecordFleakData, T>> batch) {
    List<ErrorOutput> errors = new ArrayList<>();
    List<Pair<RecordFleakData, T>> goodRecords = new ArrayList<>();

    for (int i = 0; i < batch.size(); i++) {
      Pair<RecordFleakData, T> pair = batch.get(i);
      try {
        ensureCanWriteRecord(pair.getRight());
        goodRecords.add(pair);
      } catch (Exception e) {
        log.warn("Record {} failed validation in recovery mode", i, e);
        errors.add(new ErrorOutput(pair.getLeft(), "Record validation failed: " + e.getMessage()));
      }
    }

    if (goodRecords.isEmpty()) {
      return new SimpleSinkCommand.FlushResult(0, 0, errors);
    }

    try {
      SimpleSinkCommand.FlushResult result = sendWithRetry(goodRecords);
      List<ErrorOutput> allErrors = new ArrayList<>(result.errorOutputList());
      allErrors.addAll(errors);
      return new SimpleSinkCommand.FlushResult(
          result.successCount(), result.flushedDataSize(), allErrors);
    } catch (Exception e) {
      log.error("Bulk write of validated records failed: {}", getExceptionMessage(e));
      errors.addAll(failedBatch(goodRecords, e).errorOutputList());
      return new SimpleSinkCommand.FlushResult(0, 0, errors);
    }
  }

  // ===== HELPER METHODS =====

  /**
   * Handles errors from out-of-band flushes by logging them.
   *
   * @param errors The errors to handle
   */
  protected void handleScheduledFlushErrors(List<ErrorOutput> errors) {
    log.error(
        "Out-of-band flush on node {} failed for {} records. {}: {}",
        nodeId,
        errors.size(),
        whatBecomesOfFailedRecords(),
        errors.getFirst().errorMessage());
  }

  private String whatBecomesOfFailedRecords() {
    if (!reportsRejectedWrites) {
      return "Records lost";
    }
    return givesUp()
        ? "The sink no longer retries, as the pipeline is ending"
        : "Reported to the source to dead-letter";
  }

  /**
   * Handles errors from scheduled flushes by converting snapshot to errors and logging them.
   *
   * @param snapshot The failed records
   * @param errorMessage The error message
   */
  protected void handleScheduledFlushErrors(
      List<Pair<RecordFleakData, T>> snapshot, String errorMessage) {
    List<ErrorOutput> errors =
        snapshot.stream().map(pair -> new ErrorOutput(pair.getLeft(), errorMessage)).toList();
    handleScheduledFlushErrors(errors);
  }

  /** Every record of a batch that failed with {@code failure} as an error. */
  protected final SimpleSinkCommand.FlushResult failedBatch(
      List<Pair<RecordFleakData, T>> batch, Throwable failure) {
    String message = describeFailure(failure);
    boolean destinationFailure = keepsForReplay(failure);
    List<ErrorOutput> errors =
        batch.stream()
            .map(pair -> new ErrorOutput(pair.getLeft(), message, destinationFailure))
            .toList();
    return new SimpleSinkCommand.FlushResult(0, 0, errors);
  }
}
