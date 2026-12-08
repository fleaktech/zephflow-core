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
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Runs a sink's calls to its destination on a worker thread, so that once termination starts the
 * caller stops waiting at the termination deadline, whatever timeout the client sets and whether or
 * not it answers interrupts. A write cut short fails with {@link TerminationDeadlineException}, so
 * its batch fails and the source reads it again; its worker is interrupted and left to end on its
 * own. An interrupt of the caller is passed on to the worker, whose outcome the caller then waits
 * for, and the caller keeps its interrupt flag, as when the call ran on the caller.
 *
 * <p>Known limit: a write cut short may still reach the destination after its batch failed, so the
 * records read again can arrive twice.
 */
public final class TerminationBound {
  private static final ThreadFactory WORKERS =
      Thread.ofPlatform().daemon().name("sink-destination-call-", 0).factory();

  private final CompletableFuture<Instant> deadline = new CompletableFuture<>();

  /** Only the first call counts. */
  public void startTermination(Instant terminationDeadline) {
    deadline.complete(terminationDeadline);
  }

  public boolean terminationStarted() {
    return deadline.isDone();
  }

  /** Runs a write; once the deadline has passed, a new write fails without starting. */
  public <R> R write(Callable<R> write) throws Exception {
    Instant terminationDeadline = deadline.getNow(null);
    if (terminationDeadline != null && !Instant.now().isBefore(terminationDeadline)) {
      throw new TerminationDeadlineException("The termination deadline has passed");
    }
    return callUntilTheDeadline(write, "did not finish by the termination deadline");
  }

  /**
   * Closes the sink's resources. Before termination it runs on the caller; after, it is waited for
   * only until the deadline and left to finish on its own.
   */
  public void close(Closer closer) throws IOException {
    if (!deadline.isDone()) {
      closer.close();
      return;
    }
    try {
      callUntilTheDeadline(
          () -> {
            closer.close();
            return null;
          },
          "was not closed by the termination deadline");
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
      throw new TerminationDeadlineException("The sink's destination call " + abandoned);
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Waits for the call; once termination starts, only until the deadline. */
  private void awaitResultOrDeadline(CompletableFuture<?> result)
      throws InterruptedException, TimeoutException {
    try {
      CompletableFuture.anyOf(result, deadline).get();
      if (!result.isDone()) {
        long remainingNanos = Duration.between(Instant.now(), deadline.join()).toNanos();
        if (remainingNanos <= 0) {
          throw new TimeoutException();
        }
        result.get(remainingNanos, TimeUnit.NANOSECONDS);
      }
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
