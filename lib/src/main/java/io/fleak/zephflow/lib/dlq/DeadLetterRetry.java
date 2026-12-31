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
package io.fleak.zephflow.lib.dlq;

import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.lib.utils.BufferedWriter;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import lombok.extern.slf4j.Slf4j;

/**
 * Uploads batches of dead letters, retrying each one until it is stored. It gives up only when the
 * source stops, the writer closes, the thread is interrupted, or the limit of a batch run passes.
 * From then on every upload and {@link #throwIfGivenUp()} fail, so the source cannot commit. A
 * source that cannot read a record again loses the batch after a few attempts instead.
 */
@Slf4j
final class DeadLetterRetry {
  private static final long INITIAL_DELAY_MILLIS = 1_000;
  private static final long MAX_DELAY_MILLIS = 30_000;

  /** Grid kills the process 10 s after asking it to stop, and the sinks flush in that time too. */
  static final Duration UPLOAD_TIME_AFTER_STOP = Duration.ofSeconds(4);

  private static final ThreadFactory WORKERS =
      Thread.ofPlatform().daemon().name("dead-letter-upload-", 0).factory();

  @FunctionalInterface
  interface Upload {
    /**
     * @param timeLeft until the writer's close deadline; null while it is not closing
     */
    void run(Duration timeLeft) throws Exception;
  }

  private final String destination;
  private final int maxBoundedAttempts;
  private final FleakCounter failedAttemptCounter;
  private final CompletableFuture<Void> stopped = new CompletableFuture<>();
  private final CompletableFuture<Void> closing = new CompletableFuture<>();
  private volatile long closeDeadlineNanos;
  private volatile Duration limit;
  private volatile boolean mayDrop;
  private volatile DeadLetterNotStoredException givenUp;

  /**
   * @param maxBoundedAttempts attempts per batch while closing, or when batches may be dropped
   */
  DeadLetterRetry(String destination, int maxBoundedAttempts, FleakCounter failedAttemptCounter) {
    this.destination = destination;
    this.maxBoundedAttempts = maxBoundedAttempts;
    this.failedAttemptCounter = failedAttemptCounter;
  }

  void limitTo(Duration limit) {
    this.limit = limit;
  }

  boolean isLimited() {
    return limit != null;
  }

  void allowDropping() {
    mayDrop = true;
  }

  /** An error leaves the batch unwritten and out of the buffer, so it counts as giving up. */
  <T> BufferedWriter.FlushHandler<T> guard(BufferedWriter.FlushHandler<T> upload) {
    return batch -> {
      try {
        upload.flush(batch);
      } catch (Error e) {
        givenUp = notStored("because of " + e.getClass().getSimpleName(), null);
        throw e;
      }
    };
  }

  void stop() {
    stopped.complete(null);
  }

  void close(Duration timeout) {
    closeDeadlineNanos = System.nanoTime() + timeout.toNanos();
    closing.complete(null);
  }

  void throwIfGivenUp() {
    DeadLetterNotStoredException failure = givenUp;
    if (failure != null) {
      throw new DeadLetterNotStoredException(failure.getMessage(), failure);
    }
  }

  void untilStored(String objectKey, Upload upload) {
    throwIfGivenUp();
    long startedNanos = System.nanoTime();
    long delayMillis = INITIAL_DELAY_MILLIS;
    Exception lastFailure = null;
    for (int attempt = 1; ; attempt++) {
      Duration timeLeft = timeLeftToClose();
      if (timeLeft != null && !timeLeft.isPositive()) {
        throw giveUp("before the writer's close deadline", lastFailure);
      }
      try {
        runUntilStopped(upload, timeLeft);
        return;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw giveUp("before the thread was interrupted", lastFailure);
      } catch (Exception e) {
        lastFailure = e;
      }
      // A single failure that the next attempt makes good is not an outage
      if (attempt > 1) {
        failedAttemptCounter.increase(attempt == 2 ? 2 : 1, Map.of());
      }
      if (stopped.isDone()) {
        throw giveUp("before the source stopped", lastFailure);
      }
      if (closing.isDone() && attempt >= maxBoundedAttempts) {
        throw giveUp("before the writer closed", lastFailure);
      }
      if (mayDrop && attempt >= maxBoundedAttempts) {
        throw notStored("in " + attempt + " attempts", lastFailure);
      }
      Duration retryLimit = limit;
      if (retryLimit != null
          && System.nanoTime() - startedNanos + TimeUnit.MILLISECONDS.toNanos(delayMillis)
              > retryLimit.toNanos()) {
        throw giveUp("within " + retryLimit.toMinutes() + " min", lastFailure);
      }
      log.warn(
          "Dead letters not written{}: {} failed (attempt {}), retrying in {} ms: {}",
          mayDrop ? "" : ", the source waits for them",
          objectKey,
          attempt,
          delayMillis,
          DlqWriter.describeFailure(lastFailure));
      if (!awaitRetry(delayMillis)) {
        throw giveUp("before the source stopped", lastFailure);
      }
      delayMillis = Math.min(delayMillis * 2, MAX_DELAY_MILLIS);
    }
  }

  /** Runs on a worker thread, so a store that never answers cannot hold up a stop. */
  private void runUntilStopped(Upload upload, Duration timeLeft) throws Exception {
    CompletableFuture<Void> result = new CompletableFuture<>();
    Thread worker =
        WORKERS.newThread(
            () -> {
              try {
                upload.run(timeLeft);
                result.complete(null);
              } catch (Throwable e) {
                result.completeExceptionally(e);
              }
            });
    worker.start();
    try {
      CompletableFuture<Object> resultOrStop = CompletableFuture.anyOf(result, stopped);
      if (timeLeft == null) {
        resultOrStop.get();
      } else {
        resultOrStop.get(timeLeft.toMillis(), TimeUnit.MILLISECONDS);
      }
      result.get(UPLOAD_TIME_AFTER_STOP.toMillis(), TimeUnit.MILLISECONDS);
    } catch (ExecutionException e) {
      if (e.getCause() instanceof Exception failure) {
        throw failure;
      }
      throw e;
    } catch (TimeoutException | InterruptedException e) {
      worker.interrupt();
      throw e;
    }
  }

  /** Returns false when the source stops during the wait. A close cuts the wait short. */
  private boolean awaitRetry(long delayMillis) {
    CompletableFuture<?> signal =
        closing.isDone() ? stopped : CompletableFuture.anyOf(stopped, closing);
    try {
      signal.get(delayMillis, TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      return true;
    } catch (InterruptedException e) {
      // The next attempt sees the flag and gives up
      Thread.currentThread().interrupt();
      return true;
    } catch (ExecutionException e) {
      throw new IllegalStateException(e);
    }
    return !stopped.isDone();
  }

  private Duration timeLeftToClose() {
    return closing.isDone() ? Duration.ofNanos(closeDeadlineNanos - System.nanoTime()) : null;
  }

  private DeadLetterNotStoredException giveUp(String when, Exception failure) {
    givenUp = notStored(when, failure);
    return givenUp;
  }

  /** Without the storage's exception as the cause: its message must not reach the logs. */
  private DeadLetterNotStoredException notStored(String when, Exception failure) {
    String reason = failure == null ? "" : ": " + DlqWriter.describeFailure(failure);
    return new DeadLetterNotStoredException(
        "Dead letters could not be written to " + destination + " " + when + reason, null);
  }
}
