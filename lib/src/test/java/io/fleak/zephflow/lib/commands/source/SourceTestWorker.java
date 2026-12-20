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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.utils.BoundedLogCapture;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import org.apache.logging.log4j.Level;

/** Runs and closes a real streaming source on its owner thread. */
public final class SourceTestWorker implements AutoCloseable {
  private final SimpleSourceCommand<?> command;
  private final ExecutorService executor = Executors.newSingleThreadExecutor();
  private final Future<?> execution;
  private volatile boolean stopping;

  public SourceTestWorker(SimpleSourceCommand<?> command, SourceEventAcceptor acceptor) {
    this(command, acceptor, () -> {});
  }

  public SourceTestWorker(
      SimpleSourceCommand<?> command, SourceEventAcceptor acceptor, AutoCloseable clients) {
    this.command = command;
    execution =
        executor.submit(
            () -> {
              try (clients;
                  var logs = new BoundedLogCapture(SimpleSourceCommand.class);
                  AutoCloseable retryClose =
                      () -> {
                        if (command.isInitialized()) command.terminate();
                      }) {
                command.initialize(new MetricClientProvider.NoopMetricClientProvider());
                command.execute("test_user", acceptor);

                // execute catches exceptions from the fetch loop and cleanup, then returns
                // normally.
                for (var event : logs.events()) {
                  if (event.getThreadId() != Thread.currentThread().threadId()) continue;
                  String message = event.getMessage().getFormattedMessage();
                  if (event.getLevel().isMoreSpecificThan(Level.ERROR)
                      || message.equals("failed to close raw data sampler")) {
                    fail(message, event.getThrown());
                  }
                }
                assertFalse(command.isInitialized(), "source failed to close");
                assertTrue(stopping, "source exited before stop was requested");
              }
              return null;
            });
  }

  public void await(Predicate<Duration> ready, Duration timeout, String description)
      throws Exception {
    long deadline = System.nanoTime() + timeout.toNanos();
    String failure = "timed out waiting for " + description;
    while (true) {
      long remaining = deadline - System.nanoTime();
      assertTrue(remaining > 0, failure);
      boolean observed = ready.test(Duration.ofNanos(remaining));
      // A network request can return a positive result after its deadline.
      remaining = deadline - System.nanoTime();
      assertTrue(remaining > 0, failure);
      if (observed) return;
      try {
        execution.get(
            Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(100)), TimeUnit.NANOSECONDS);
        fail("source exited while waiting for " + description);
      } catch (TimeoutException pending) {
        // Check readiness again while the worker is still running.
      }
    }
  }

  @Override
  public void close() throws Exception {
    try {
      stopping = true;
      command.requestStop();
      // The Event Hubs processor allows 30s to stop after the current fetch.
      execution.get(45, TimeUnit.SECONDS);
    } finally {
      execution.cancel(true);
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS), "source worker did not stop");
    }
  }
}
