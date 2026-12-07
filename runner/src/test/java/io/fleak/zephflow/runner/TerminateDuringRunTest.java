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
import io.fleak.zephflow.api.ScalarSinkCommand;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.noop.NoopConfigParser;
import io.fleak.zephflow.lib.commands.noop.NoopConfigValidator;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * A stateless pipeline runs without the pipeline lock, so terminate() closes a sink while a record
 * is still being written. The record must reach the source as a terminated pipeline, never as a
 * node failure the source would dead-letter, or drop and commit.
 */
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class TerminateDuringRunTest {

  private static final String SINK_ID = "sink";
  private static final Duration WAIT = Duration.ofSeconds(10);

  record Outcome(boolean terminateReturnedWhileWriting, String runFailure) {}

  @Test
  void aRecordInFlightWithDlqReachesTheSourceAsPipelineTerminated() throws Exception {
    assertEquals(new Outcome(true, "PipelineTerminatedException"), terminateWhileWriting(true));
  }

  @Test
  void aRecordInFlightWithoutDlqReachesTheSourceAsPipelineTerminated() throws Exception {
    assertEquals(new Outcome(true, "PipelineTerminatedException"), terminateWhileWriting(false));
  }

  private static Outcome terminateWhileWriting(boolean useDlq) throws InterruptedException {
    ClosingSink sink = new ClosingSink();
    NoSourceDagRunner runner = runnerOf(sink, useDlq);
    AtomicReference<String> runFailure = new AtomicReference<>();
    Thread writer =
        Thread.ofPlatform()
            .daemon()
            .start(
                () -> {
                  try {
                    runner.run(
                        List.of((RecordFleakData) FleakData.wrap(Map.of("id", "in-flight"))),
                        "user",
                        new NoSourceDagRunner.DagRunConfig(true, false));
                  } catch (RuntimeException e) {
                    runFailure.set(e.getClass().getSimpleName());
                  }
                });
    sink.writing.await();
    Thread terminator = Thread.ofPlatform().daemon().start(runner::terminate);
    boolean terminateReturned = terminator.join(WAIT);
    writer.join(WAIT);
    return new Outcome(terminateReturned, runFailure.get());
  }

  private static NoSourceDagRunner runnerOf(OperatorCommand sink, boolean useDlq) {
    Dag<OperatorCommand> dag =
        new Dag<>(
            List.of(Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(sink).build()),
            List.of());
    return new NoSourceDagRunner(
        List.of(Edge.builder().from("source").to(SINK_ID).build()),
        dag,
        mock(MetricClientProvider.class),
        mock(DagRunCounters.class),
        useDlq);
  }

  /** Blocks a write until terminate closes the sink, then fails it as a closed client would. */
  private static class ClosingSink extends ScalarSinkCommand {
    final CountDownLatch writing = new CountDownLatch(1);
    final CountDownLatch closed = new CountDownLatch(1);

    ClosingSink() {
      super(
          SINK_ID, JobContext.builder().build(), new NoopConfigParser(), new NoopConfigValidator());
    }

    @Override
    public String commandName() {
      return "closingSink";
    }

    @Override
    protected ExecutionContext createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      return closed::countDown;
    }

    @Override
    public SinkResult writeToSink(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      writing.countDown();
      try {
        closed.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      throw new IllegalStateException("sink is closed");
    }
  }
}
