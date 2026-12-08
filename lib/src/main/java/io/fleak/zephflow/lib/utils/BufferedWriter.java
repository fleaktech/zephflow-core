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
package io.fleak.zephflow.lib.utils;

import java.io.Closeable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;

/**
 * A reusable buffered writer component that provides: - Thread-safe buffer management - Batch size
 * threshold triggering - Scheduled flush timer - Configurable flush handler callback
 *
 * <p>This component uses composition to allow any class to have buffered write capability without
 * inheritance constraints.
 */
@Slf4j
public class BufferedWriter<T> implements Closeable {
  private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(30);

  private final int batchSize;
  private final long flushIntervalMs;
  private final FlushHandler<T> flushHandler;
  private final String threadName;
  private final boolean syncMode;
  private final Duration closeTimeout;

  private List<T> buffer = new ArrayList<>();
  private final Object bufferLock;
  // Held from taking a batch out of the buffer until its flush handler returns
  private final Object flushLock = new Object();
  private ScheduledExecutorService scheduler;
  private ScheduledFuture<?> flushTask;
  private volatile boolean started = false;
  private volatile boolean closed = false;
  // Threads running the flush handler on a batch taken from the buffer; guarded by bufferLock
  private final List<Thread> flushingThreads = new ArrayList<>();
  private final CountDownLatch closeFinished = new CountDownLatch(1);

  @FunctionalInterface
  public interface FlushHandler<T> {
    void flush(List<T> batch) throws Exception;
  }

  public BufferedWriter(
      int batchSize, long flushIntervalMs, FlushHandler<T> flushHandler, String threadName) {
    this(batchSize, flushIntervalMs, flushHandler, threadName, false);
  }

  public BufferedWriter(
      int batchSize,
      long flushIntervalMs,
      FlushHandler<T> flushHandler,
      String threadName,
      boolean syncMode) {
    this(
        batchSize,
        flushIntervalMs,
        flushHandler,
        threadName,
        syncMode,
        CLOSE_TIMEOUT,
        new Object());
  }

  BufferedWriter(
      int batchSize,
      long flushIntervalMs,
      FlushHandler<T> flushHandler,
      String threadName,
      boolean syncMode,
      Duration closeTimeout,
      Object bufferLock) {
    this.batchSize = batchSize;
    this.flushIntervalMs = flushIntervalMs;
    this.flushHandler = flushHandler;
    this.threadName = threadName;
    this.syncMode = syncMode;
    this.closeTimeout = closeTimeout;
    this.bufferLock = bufferLock;
  }

  public synchronized void start() {
    if (started) {
      log.warn("BufferedWriter already started, skipping");
      return;
    }

    if (syncMode) {
      log.debug("Sync mode enabled, timer-based flushing disabled");
      started = true;
      return;
    }

    if (flushIntervalMs <= 0) {
      throw new IllegalArgumentException(
          "flushIntervalMs must be positive, but was: " + flushIntervalMs);
    }

    log.info(
        "Starting BufferedWriter with interval {}ms, batchSize={}, thread: {}",
        flushIntervalMs,
        batchSize,
        threadName);

    scheduler =
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t = new Thread(r, threadName);
              t.setDaemon(true);
              return t;
            });

    flushTask =
        scheduler.scheduleWithFixedDelay(
            this::scheduledFlush,
            Math.min(flushIntervalMs, 1000),
            flushIntervalMs,
            TimeUnit.MILLISECONDS);

    started = true;
    log.info("BufferedWriter started successfully");
  }

  public void write(T item) {
    write(List.of(item));
  }

  public void write(List<T> items) {
    write(items, true);
  }

  /**
   * Writes items to the buffer with optional auto-flush.
   *
   * @param items The items to write
   * @param autoFlush If true, triggers flush when batch size reached or in sync mode
   */
  public void write(List<T> items, boolean autoFlush) {
    boolean full = false;

    synchronized (bufferLock) {
      // Checked under the lock close() sets it with, so no write lands after the final flush
      if (closed) {
        throw new IllegalStateException("BufferedWriter is closed");
      }
      buffer.addAll(items);
      log.debug(
          "Added {} items to buffer. Buffer size: {} / {}", items.size(), buffer.size(), batchSize);

      if (autoFlush && (syncMode || buffer.size() >= batchSize)) {
        log.info(
            "Triggering flush: syncMode={}, bufferSize={}, batchSize={}",
            syncMode,
            buffer.size(),
            batchSize);
        full = true;
      }
    }

    if (full) {
      flush();
    }
  }

  /**
   * Checks if the buffer has reached the batch size threshold.
   *
   * @return true if buffer size >= batchSize or in sync mode
   */
  public boolean shouldFlush() {
    synchronized (bufferLock) {
      return syncMode || buffer.size() >= batchSize;
    }
  }

  /**
   * Hands every item written before the call to the flush handler and returns once it is done,
   * including a batch the timer thread is flushing at that moment.
   */
  public void flush() {
    synchronized (flushLock) {
      flushBuffered();
    }
  }

  private void flushBuffered() {
    List<T> toFlush;
    synchronized (bufferLock) {
      if (buffer.isEmpty()) {
        return;
      }
      toFlush = takeBatchToFlush();
    }
    flushTakenBatch(toFlush);
  }

  public List<T> flushAndGet() {
    synchronized (bufferLock) {
      if (buffer.isEmpty()) {
        return List.of();
      }
      return swapBuffer();
    }
  }

  private void scheduledFlush() {
    try {
      synchronized (flushLock) {
        List<T> toFlush;
        synchronized (bufferLock) {
          if (buffer.isEmpty()) {
            log.trace("Scheduled flush skipped: buffer empty");
            return;
          }
          log.info("Scheduled flush triggered: {} items buffered", buffer.size());
          toFlush = takeBatchToFlush();
        }
        flushTakenBatch(toFlush);
      }
    } catch (Exception e) {
      log.error("Error during scheduled flush", e);
    } catch (Error e) {
      log.error("Fatal error during scheduled flush - scheduler will stop", e);
      throw e;
    }
  }

  private void doFlush(List<T> batch) {
    if (batch.isEmpty()) {
      return;
    }
    log.info("Flushing {} items", batch.size());
    try {
      flushHandler.flush(batch);
    } catch (Exception e) {
      log.error("Error during flush", e);
    }
  }

  /** Takes the buffer for the flush handler; call under bufferLock. */
  private List<T> takeBatchToFlush() {
    List<T> batch = swapBuffer();
    if (!batch.isEmpty()) {
      flushingThreads.add(Thread.currentThread());
    }
    return batch;
  }

  private void flushTakenBatch(List<T> batch) {
    if (batch.isEmpty()) {
      return;
    }
    try {
      doFlush(batch);
    } finally {
      synchronized (bufferLock) {
        flushingThreads.remove(Thread.currentThread());
        bufferLock.notifyAll();
      }
    }
  }

  /**
   * Waits until {@code deadline} for flushes other threads started before close, so close returns
   * after them. A flush handler that closes its own writer does not wait for itself.
   */
  private void awaitOtherFlushes(long deadline) {
    Thread current = Thread.currentThread();
    synchronized (bufferLock) {
      while (flushingThreads.stream().anyMatch(thread -> thread != current)) {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
          log.warn("Closing with flushes still running");
          return;
        }
        try {
          TimeUnit.NANOSECONDS.timedWait(bufferLock, remaining);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }

  private List<T> swapBuffer() {
    List<T> snapshot = buffer;
    buffer = new ArrayList<>();
    return snapshot;
  }

  public int getBufferSize() {
    synchronized (bufferLock) {
      return buffer.size();
    }
  }

  /**
   * Stops the scheduler, flushes what is buffered and waits for flushes already running, all within
   * one close timeout. A later close waits for the first one to finish, except from a flush
   * handler, which returns at once so that it never waits on its own flush.
   */
  @Override
  public void close() {
    boolean firstClose;
    boolean flushing;
    synchronized (bufferLock) {
      firstClose = !closed;
      closed = true;
      flushing = flushingThreads.contains(Thread.currentThread());
    }
    if (!firstClose) {
      if (!flushing) awaitCloseFinished();
      return;
    }
    try {
      long deadline = System.nanoTime() + closeTimeout.toNanos();
      stopScheduler(deadline);
      // Not under flushLock: a hung flush on another thread is waited for only until the deadline
      flushBuffered();
      awaitOtherFlushes(deadline);
    } finally {
      closeFinished.countDown();
    }
  }

  private void awaitCloseFinished() {
    try {
      closeFinished.await();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private synchronized void stopScheduler(long deadline) {
    if (flushTask != null) {
      log.debug("Cancelling flush task");
      flushTask.cancel(false);
      flushTask = null;
    }
    if (scheduler == null) {
      return;
    }
    log.debug("Shutting down scheduler");
    scheduler.shutdown();
    try {
      if (!scheduler.awaitTermination(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) {
        log.warn("Scheduler did not terminate in time, forcing shutdown");
        scheduler.shutdownNow();
      }
    } catch (InterruptedException e) {
      log.warn("Interrupted while waiting for scheduler to terminate");
      scheduler.shutdownNow();
      Thread.currentThread().interrupt();
    }
    scheduler = null;
  }

  /** Stops scheduled work and discards buffered records without invoking the flush handler. */
  public void abort() {
    synchronized (bufferLock) {
      if (closed) return;
      closed = true;
    }
    try {
      synchronized (this) {
        if (flushTask != null) {
          flushTask.cancel(true);
          flushTask = null;
        }
        ExecutorShutdown.awaitExit(scheduler, true);
        scheduler = null;
      }
      synchronized (bufferLock) {
        buffer.clear();
      }
    } finally {
      closeFinished.countDown();
    }
  }
}
