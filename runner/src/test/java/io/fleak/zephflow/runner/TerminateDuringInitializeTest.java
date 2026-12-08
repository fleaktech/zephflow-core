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
package io.fleak.zephflow.runner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(value = 30, unit = TimeUnit.SECONDS)
class TerminateDuringInitializeTest {

  private static final String NODE_ID = "sink";
  private static final Duration WAIT = Duration.ofSeconds(10);

  record Outcome(
      boolean terminateReturnedWhileInitializing,
      int contextsCreated,
      int contextsClosed,
      boolean initialized,
      String failure) {}

  /** Where the command's initialization waits for the test to let it go on. */
  enum Pause {
    WHILE_CREATING_CONTEXT,
    AFTER_PUBLISHING_CONTEXT
  }

  @Test
  void closesAContextWhoseInitializationFinishesAfterTerminate() throws Exception {
    assertEquals(
        new Outcome(true, 1, 1, false, "PipelineTerminatedException"),
        terminateWhileInitializing(
            new ControlledCommand(Pause.WHILE_CREATING_CONTEXT, false, false)));
  }

  @Test
  void closesAContextPublishedByAnInitializationThatThenFails() throws Exception {
    assertEquals(
        new Outcome(true, 1, 1, false, "PipelineTerminatedException"),
        terminateWhileInitializing(
            new ControlledCommand(Pause.WHILE_CREATING_CONTEXT, true, false)));
  }

  @Test
  void closesAContextOnceWhenClosingItFails() throws Exception {
    assertEquals(
        new Outcome(true, 1, 1, true, "PipelineTerminatedException"),
        terminateWhileInitializing(
            new ControlledCommand(Pause.AFTER_PUBLISHING_CONTEXT, false, true)));
  }

  @Test
  void refusesToInitializeAfterTerminate() {
    ControlledCommand command = new ControlledCommand(Pause.WHILE_CREATING_CONTEXT, false, false);
    command.release.countDown();
    NoSourceDagRunner runner = runnerOf(command);
    runner.terminate();

    String failure = null;
    try {
      runner.initializeCommands();
    } catch (RuntimeException e) {
      failure = e.getClass().getSimpleName();
    }

    assertEquals(
        new Outcome(true, 0, 0, false, "PipelineTerminatedException"),
        command.outcome(true, failure));
  }

  private static Outcome terminateWhileInitializing(ControlledCommand command)
      throws InterruptedException {
    NoSourceDagRunner runner = runnerOf(command);
    AtomicReference<String> failure = new AtomicReference<>();
    Thread initializer =
        Thread.ofPlatform()
            .daemon()
            .start(
                () -> {
                  try {
                    runner.initializeCommands();
                  } catch (RuntimeException e) {
                    failure.set(e.getClass().getSimpleName());
                  }
                });
    boolean terminateReturned;
    try {
      command.paused.await();
      Thread terminator = Thread.ofPlatform().daemon().start(runner::terminate);
      terminateReturned = terminator.join(WAIT);
    } finally {
      command.release.countDown();
    }
    initializer.join(WAIT);
    return command.outcome(terminateReturned, failure.get());
  }

  private static NoSourceDagRunner runnerOf(OperatorCommand command) {
    Dag<OperatorCommand> dag =
        new Dag<>(
            List.of(Node.<OperatorCommand>builder().id(NODE_ID).nodeContent(command).build()),
            List.of());
    return new NoSourceDagRunner(
        List.of(Edge.builder().from("source").to(NODE_ID).build()),
        dag,
        mock(MetricClientProvider.class),
        mock(DagRunCounters.class),
        false);
  }

  private static class ControlledCommand extends OperatorCommand {
    final CountDownLatch paused = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicInteger contextsCreated = new AtomicInteger();
    final AtomicInteger contextsClosed = new AtomicInteger();
    private final Pause pause;
    private final boolean failsAfterPublishing;
    private final boolean closeFails;

    ControlledCommand(Pause pause, boolean failsAfterPublishing, boolean closeFails) {
      super(NODE_ID, null, config -> null, (config, nodeId, jobContext) -> {});
      this.pause = pause;
      this.failsAfterPublishing = failsAfterPublishing;
      this.closeFails = closeFails;
    }

    @Override
    public String commandName() {
      return "controlled";
    }

    @Override
    public void initialize(MetricClientProvider metricClientProvider) {
      super.initialize(metricClientProvider);
      if (pause == Pause.AFTER_PUBLISHING_CONTEXT) {
        pauseUntilReleased();
      }
      if (failsAfterPublishing) {
        throw new IllegalStateException("wiring failed after the context was published");
      }
    }

    @Override
    protected ExecutionContext createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      contextsCreated.incrementAndGet();
      if (pause == Pause.WHILE_CREATING_CONTEXT) {
        pauseUntilReleased();
      }
      return () -> {
        contextsClosed.incrementAndGet();
        if (closeFails) {
          throw new IOException("close failed");
        }
      };
    }

    private void pauseUntilReleased() {
      paused.countDown();
      try {
        release.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }

    Outcome outcome(boolean terminateReturned, String failure) {
      return new Outcome(
          terminateReturned, contextsCreated.get(), contextsClosed.get(), isInitialized(), failure);
    }
  }
}
