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

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Ends a sink's calls to its destination at the termination deadline once termination starts. A
 * write cut short fails with {@link TerminationDeadlineException}, so its batch fails and the
 * source reads it again.
 *
 * <p>{@link #write} runs the call on a worker thread, so the caller stops waiting at the deadline
 * whatever timeout the client sets and whether or not it answers interrupts; the worker is
 * interrupted and left to end on its own. An interrupt of the caller is passed on to the worker,
 * whose outcome the caller then waits for, and the caller keeps its interrupt flag, as when the
 * call ran on the caller. A thread per call costs tens of microseconds: use it for a call that
 * sends a batch.
 *
 * <p>{@link #writeOnCaller} is for a call made for every record. Before termination starts it runs
 * the call on the caller, at no cost; one still running at the deadline is interrupted there. From
 * the start of termination on it runs calls as {@link #write} does.
 *
 * <p>Known limits: a write cut short may still reach the destination after its batch failed, so the
 * records read again can arrive twice. A call that {@link #writeOnCaller} started on the caller
 * before termination, in a client that does not answer interrupts, ends only when the client gives
 * up. The deadline's interrupt and one of the caller's own share the thread's one interrupt flag:
 * when both arrive during the same call, the caller's own can be lost or the deadline's left set.
 */
public final class TerminationBound {
  private static final String DID_NOT_FINISH =
      "The sink's destination call did not finish by the termination deadline";
  private static final ThreadFactory WORKERS =
      Thread.ofPlatform().daemon().name("sink-destination-call-", 0).factory();

  private static final ThreadFactory DEADLINE_WATCHERS =
      Thread.ofPlatform().daemon().name("sink-termination-deadline-", 0).factory();

  private volatile Deadline deadline = new Deadline(null, new CompletableFuture<>());
  private final Set<CallerWrite> callerWrites = ConcurrentHashMap.newKeySet();

  /** A later call can only bring the deadline earlier. */
  public synchronized void startTermination(Instant terminationDeadline) {
    Deadline current = deadline;
    if (current.at() != null && !terminationDeadline.isBefore(current.at())) {
      return;
    }
    deadline = new Deadline(terminationDeadline, new CompletableFuture<>());
    current.replaced().complete(null);
    if (current.at() == null && !callerWrites.isEmpty()) {
      DEADLINE_WATCHERS.newThread(this::cutCallerWritesShortAtTheDeadline).start();
    }
  }

  public boolean terminationStarted() {
    return deadline.at() != null;
  }

  /** Runs a write; once the deadline has passed, a new write fails without starting. */
  public <R> R write(Callable<R> write) throws Exception {
    Instant terminationDeadline = deadline.at();
    if (terminationDeadline != null && !Instant.now().isBefore(terminationDeadline)) {
      throw new TerminationDeadlineException("The termination deadline has passed");
    }
    return callUntilTheDeadline(write, DID_NOT_FINISH);
  }

  /**
   * Runs a write made for every record. Before termination it runs on the caller; one still running
   * at the deadline is interrupted and fails once the call ends. After, it runs as {@link #write}.
   */
  public <R> R writeOnCaller(Callable<R> write) throws Exception {
    if (terminationStarted()) {
      return write(write);
    }
    CallerWrite onCaller = new CallerWrite(Thread.currentThread());
    callerWrites.add(onCaller);
    try {
      // Read again after registering, so termination either sees this write or is seen here
      if (!terminationStarted()) {
        return onCaller.call(write);
      }
    } finally {
      callerWrites.remove(onCaller);
      onCaller.end(false);
    }
    return write(write);
  }

  private void cutCallerWritesShortAtTheDeadline() {
    try {
      while (true) {
        Deadline current = deadline;
        long remainingNanos = Duration.between(Instant.now(), current.at()).toNanos();
        if (remainingNanos <= 0) {
          break;
        }
        // Returns early when the deadline is brought earlier, to wait against the new one
        current.replaced().get(remainingNanos, TimeUnit.NANOSECONDS);
      }
    } catch (TimeoutException atTheDeadline) {
      // Cut below
    } catch (InterruptedException | ExecutionException e) {
      return;
    }
    callerWrites.forEach(CallerWrite::cutShort);
  }

  /**
   * Closes the sink's resources. Before termination it runs on the caller; after, it is waited for
   * only until the deadline and left to finish on its own.
   */
  public void close(Closer closer) throws IOException {
    if (!terminationStarted()) {
      closer.close();
      return;
    }
    try {
      callUntilTheDeadline(
          () -> {
            closer.close();
            return null;
          },
          "The sink's destination call was not closed by the termination deadline");
    } catch (IOException | RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new IOException(e);
    }
  }

  private <R> R callUntilTheDeadline(Callable<R> call, String abandoned) throws Exception {
    boolean interrupted = Thread.interrupted();
    boolean interruptAtStart = interrupted;
    CompletableFuture<R> result = new CompletableFuture<>();
    Thread worker =
        WORKERS.newThread(
            () -> {
              if (interruptAtStart) {
                Thread.currentThread().interrupt();
              }
              try {
                result.complete(call.call());
              } catch (Throwable failure) {
                result.completeExceptionally(failure);
              }
            });
    worker.start();
    try {
      while (!result.isDone()) {
        try {
          awaitResultOrDeadline(result);
        } catch (InterruptedException e) {
          interrupted = true;
          worker.interrupt();
        }
      }
      return resultOf(result);
    } catch (TimeoutException e) {
      worker.interrupt();
      throw new TerminationDeadlineException(abandoned);
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Waits for the call; once termination starts, only until the deadline. Returns early when the
   * deadline is set or brought earlier, so the caller waits again against the new one.
   */
  private void awaitResultOrDeadline(CompletableFuture<?> result)
      throws InterruptedException, TimeoutException {
    Deadline current = deadline;
    CompletableFuture<Object> resultOrReplaced =
        CompletableFuture.anyOf(result, current.replaced());
    try {
      if (current.at() == null) {
        resultOrReplaced.get();
        return;
      }
      long remainingNanos = Duration.between(Instant.now(), current.at()).toNanos();
      if (remainingNanos <= 0) {
        throw new TimeoutException();
      }
      resultOrReplaced.get(remainingNanos, TimeUnit.NANOSECONDS);
    } catch (ExecutionException failedCall) {
      // The call failed; resultOf reports it.
    }
  }

  private static <R> R resultOf(CompletableFuture<R> result) throws Exception {
    try {
      return result.get();
    } catch (ExecutionException e) {
      switch (e.getCause()) {
        case Exception failure -> throw failure;
        case Error failure -> throw failure;
        default -> throw e;
      }
    }
  }

  /** A call running on its caller, which the deadline watcher interrupts once. */
  private static final class CallerWrite {
    private final Thread caller;
    private boolean ended;
    private boolean cutShort;
    private boolean interruptedByTheWatcher;

    CallerWrite(Thread caller) {
      this.caller = caller;
    }

    <R> R call(Callable<R> write) throws Exception {
      try {
        R result = write.call();
        end(false);
        return result;
      } catch (InterruptedException e) {
        throw end(true) ? new TerminationDeadlineException(DID_NOT_FINISH) : e;
      } catch (Exception e) {
        throw end(false) ? new TerminationDeadlineException(DID_NOT_FINISH) : e;
      }
    }

    synchronized void cutShort() {
      if (ended) {
        return;
      }
      cutShort = true;
      // An interrupt the caller already had is its own and stays with it
      interruptedByTheWatcher = !caller.isInterrupted();
      caller.interrupt();
    }

    /**
     * Ends the call on its caller, once, and returns whether it was cut short. The watcher's
     * interrupt is taken back off the caller; an interrupt of the caller's own that ended the call
     * stays with the caller, as on the worker path.
     */
    synchronized boolean end(boolean byAnInterruptedException) {
      if (ended) {
        return cutShort;
      }
      ended = true;
      if (interruptedByTheWatcher) {
        Thread.interrupted();
      } else if (byAnInterruptedException) {
        Thread.currentThread().interrupt();
      }
      return cutShort;
    }
  }

  /** The termination deadline, null before termination; {@code replaced} completes on a change. */
  private record Deadline(Instant at, CompletableFuture<Void> replaced) {}

  @FunctionalInterface
  public interface Closer {
    void close() throws IOException;
  }

  /** A destination call cut short at the termination deadline; its batch is read again. */
  public static final class TerminationDeadlineException extends RuntimeException {
    TerminationDeadlineException(String message) {
      super(message);
    }
  }
}
