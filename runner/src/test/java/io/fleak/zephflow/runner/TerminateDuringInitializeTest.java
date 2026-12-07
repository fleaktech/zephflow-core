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

  record Lifecycle(int contextsCreated, int contextsClosed, boolean initialized, String failure) {}

  @Test
  void closesAContextWhoseInitializationFinishesAfterTerminate() throws Exception {
    BlockingCommand command = new BlockingCommand();
    NoSourceDagRunner runner = runnerOf(command);
    AtomicReference<String> failure = new AtomicReference<>();
    Thread initializer =
        Thread.ofPlatform()
            .start(
                () -> {
                  try {
                    runner.initializeCommands();
                  } catch (RuntimeException e) {
                    failure.set(e.getClass().getSimpleName());
                  }
                });
    command.creating.await();

    runner.terminate();
    command.release.countDown();
    initializer.join();

    assertEquals(
        new Lifecycle(1, 1, false, "IllegalStateException"), command.lifecycle(failure.get()));
  }

  @Test
  void refusesToInitializeAfterTerminate() {
    BlockingCommand command = new BlockingCommand();
    command.release.countDown();
    NoSourceDagRunner runner = runnerOf(command);
    runner.terminate();

    String failure = null;
    try {
      runner.initializeCommands();
    } catch (RuntimeException e) {
      failure = e.getClass().getSimpleName();
    }

    assertEquals(new Lifecycle(0, 0, false, "IllegalStateException"), command.lifecycle(failure));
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

  private static class BlockingCommand extends OperatorCommand {
    final CountDownLatch creating = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicInteger contextsCreated = new AtomicInteger();
    final AtomicInteger contextsClosed = new AtomicInteger();

    BlockingCommand() {
      super(NODE_ID, null, config -> null, (config, nodeId, jobContext) -> {});
    }

    @Override
    public String commandName() {
      return "blocking";
    }

    @Override
    protected ExecutionContext createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      contextsCreated.incrementAndGet();
      creating.countDown();
      try {
        release.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
      return contextsClosed::incrementAndGet;
    }

    Lifecycle lifecycle(String failure) {
      return new Lifecycle(contextsCreated.get(), contextsClosed.get(), isInitialized(), failure);
    }
  }
}
