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
import io.fleak.zephflow.api.ScalarCommand;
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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A stateless pipeline runs without the pipeline lock, so terminate() closes the commands while a
 * record is still in flight. The record must reach the source as a terminated pipeline, never as a
 * node failure the source would dead-letter, or drop and commit. terminate() must not wait for it.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class TerminateDuringRunTest {

  private static final Duration WAIT = Duration.ofSeconds(10);

  record Outcome(boolean terminateReturnedWhileHeld, boolean runFinished, String runFailure) {}

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRecordInFlightAtAClosedSinkWithDlqReachesTheSourceAsPipelineTerminated(boolean compiled)
      throws Exception {
    HeldSink sink = new HeldSink();
    assertEquals(
        new Outcome(true, true, "PipelineTerminatedException"),
        terminateWhileHeld(
            sink.held, runnerOf(compiled, List.of(node("sink", sink)), List.of("sink"), true)));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRecordInFlightAtAClosedSinkWithoutDlqReachesTheSourceAsPipelineTerminated(boolean compiled)
      throws Exception {
    HeldSink sink = new HeldSink();
    assertEquals(
        new Outcome(true, true, "PipelineTerminatedException"),
        terminateWhileHeld(
            sink.held, runnerOf(compiled, List.of(node("sink", sink)), List.of("sink"), false)));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRecordReachingASourceBranchClosedMeanwhileReachesTheSourceAsPipelineTerminated(
      boolean compiled) throws Exception {
    HeldPassThrough passThrough = new HeldPassThrough();
    HeldSink sink = new HeldSink();
    sink.held.release.countDown();
    NoSourceDagRunner runner =
        runnerOf(
            compiled,
            List.of(node("pass", passThrough), node("sink", sink)),
            List.of("pass", "sink"),
            true);
    assertEquals(
        new Outcome(true, true, "PipelineTerminatedException"),
        terminateWhileHeld(passThrough.held, runner));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRecordFailedByTerminateDoesNotWaitForTheOtherCommandsToClose(boolean compiled)
      throws Exception {
    HeldSink sink = new HeldSink();
    SlowClosingSink slowSink = new SlowClosingSink();
    NoSourceDagRunner runner =
        runnerOf(
            compiled, List.of(node("sink", sink), node("slow", slowSink)), List.of("sink"), true);
    AtomicReference<String> runFailure = new AtomicReference<>();
    Thread writer = startRun(runner, runFailure);
    Thread terminator = null;
    try {
      sink.held.entered.await();
      terminator = Thread.ofPlatform().daemon().start(runner::terminate);
      slowSink.closing.await();
      sink.held.release.countDown();
      boolean runFinished = writer.join(WAIT);
      assertEquals(
          new Outcome(false, true, "PipelineTerminatedException"),
          new Outcome(!terminator.isAlive(), runFinished, runFailure.get()));
    } finally {
      sink.held.release.countDown();
      slowSink.closeRelease.countDown();
      writer.join(WAIT);
      if (terminator != null) terminator.join(WAIT);
    }
  }

  /**
   * Holds a record in a command and terminates the runner; only once terminate() has returned is
   * the record let go on.
   */
  private static Outcome terminateWhileHeld(Hold held, NoSourceDagRunner runner)
      throws InterruptedException {
    AtomicReference<String> runFailure = new AtomicReference<>();
    Thread writer = startRun(runner, runFailure);
    try {
      held.entered.await();
      Thread terminator = Thread.ofPlatform().daemon().start(runner::terminate);
      boolean terminateReturned = terminator.join(WAIT);
      held.release.countDown();
      boolean runFinished = writer.join(WAIT);
      return new Outcome(terminateReturned, runFinished, runFailure.get());
    } finally {
      held.release.countDown();
      writer.join(WAIT);
    }
  }

  private static Thread startRun(NoSourceDagRunner runner, AtomicReference<String> runFailure) {
    return Thread.ofPlatform()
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
  }

  private static Node<OperatorCommand> node(String id, OperatorCommand command) {
    return Node.<OperatorCommand>builder().id(id).nodeContent(command).build();
  }

  private static NoSourceDagRunner runnerOf(
      boolean compiled,
      List<Node<OperatorCommand>> nodes,
      List<String> fedBySource,
      boolean useDlq) {
    return GeneratedCodeProbe.runner(
        compiled,
        fedBySource.stream().map(id -> Edge.builder().from("source").to(id).build()).toList(),
        new Dag<>(nodes, List.of()),
        mock(MetricClientProvider.class),
        mock(DagRunCounters.class),
        useDlq);
  }

  /** Where a command holds a record until the test lets it go on. */
  private static class Hold {
    final CountDownLatch entered = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);

    void await() {
      entered.countDown();
      try {
        release.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Holds a write, then fails it if the sink was closed meanwhile, as a closed client would. */
  private static class HeldSink extends ScalarSinkCommand {
    final Hold held = new Hold();
    volatile boolean closed;

    HeldSink() {
      super(
          "sink", JobContext.builder().build(), new NoopConfigParser(), new NoopConfigValidator());
    }

    @Override
    public String commandName() {
      return "heldSink";
    }

    @Override
    protected ExecutionContext createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      return () -> closed = true;
    }

    @Override
    public SinkResult writeToSink(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      held.await();
      if (closed) throw new IllegalStateException("sink is closed");
      return new SinkResult(events.size(), events.size(), List.of());
    }
  }

  /** A sink whose close blocks until the test lets it go on. */
  private static class SlowClosingSink extends HeldSink {
    final CountDownLatch closing = new CountDownLatch(1);
    final CountDownLatch closeRelease = new CountDownLatch(1);

    @Override
    protected ExecutionContext createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      return () -> {
        closing.countDown();
        try {
          closeRelease.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      };
    }
  }

  private static class HeldPassThrough extends ScalarCommand {
    final Hold held = new Hold();

    HeldPassThrough() {
      super(
          "pass", JobContext.builder().build(), new NoopConfigParser(), new NoopConfigValidator());
    }

    @Override
    public String commandName() {
      return "heldPassThrough";
    }

    @Override
    protected ExecutionContext createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      return () -> {};
    }

    @Override
    protected List<RecordFleakData> processOneEvent(
        RecordFleakData event, String callingUser, ExecutionContext context) {
      held.await();
      return List.of(event);
    }
  }
}
