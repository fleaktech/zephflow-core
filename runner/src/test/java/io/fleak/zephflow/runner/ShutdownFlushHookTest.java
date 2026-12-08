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

import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_TAG_ENV;
import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_TAG_SERVICE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.ScalarCommand;
import io.fleak.zephflow.api.SourceCommand;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sample.SampleCommandFactory;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class ShutdownFlushHookTest {

  private final SourceCommand source = mock(SourceCommand.class);
  private final NoSourceDagRunner runner = mock(NoSourceDagRunner.class);
  private final ShutdownFlushHook hook =
      new ShutdownFlushHook(source, runner, Duration.ofMillis(200));

  record Preparation(List<String> calls, boolean deadlineNineSecondsAfterSigterm) {}

  @Test
  void preparesTheRunnerForTerminationAtOnceWithADeadlineBeforeGridKillsTheProcess() {
    List<String> calls = new CopyOnWriteArrayList<>();
    AtomicReference<Instant> deadline = new AtomicReference<>();
    doAnswer(
            invocation -> {
              calls.add("prepareForTermination");
              deadline.set(invocation.getArgument(0));
              return null;
            })
        .when(runner)
        .prepareForTermination(any());
    when(source.requestStop())
        .thenAnswer(
            invocation -> {
              calls.add("requestStop");
              return true;
            });

    Instant sigterm = Instant.now();
    hook.stopAndFlush();
    Instant flushed = Instant.now();

    assertEquals(
        new Preparation(List.of("prepareForTermination", "requestStop"), true),
        new Preparation(
            calls,
            deadline.get() != null
                && !deadline.get().isBefore(sigterm.plusSeconds(9))
                && !deadline.get().isAfter(flushed.plusSeconds(9))));
  }

  @Test
  void waitsForATerminationThePipelineThreadAlreadyStarted() throws Exception {
    BlockingFinalWriteSink sink = new BlockingFinalWriteSink();
    NoSourceDagRunner realRunner =
        new NoSourceDagRunner(
            List.of(Edge.builder().from("source").to("sample").build()),
            new Dag<>(
                List.of(node("sample", sample()), node("sink", sink)),
                List.of(Edge.builder().from("sample").to("sink").build())),
            new MetricClientProvider.NoopMetricClientProvider(),
            mock(DagRunCounters.class),
            false);
    realRunner.run(
        List.of((RecordFleakData) FleakData.wrap(Map.of("host", "a"))),
        "user",
        new NoSourceDagRunner.DagRunConfig(false, false));
    sink.blockWrites = true;
    Thread pipelineThread = Thread.ofPlatform().daemon().start(realRunner::terminate);
    assertTrue(sink.writing.await(10, TimeUnit.SECONDS), "the final flush never wrote");
    when(source.requestStop()).thenReturn(true);
    Thread.ofPlatform()
        .daemon()
        .start(
            () -> {
              try {
                Thread.sleep(1000);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              sink.events.add("final write finished");
              sink.release.countDown();
            });

    new ShutdownFlushHook(source, realRunner, Duration.ofMillis(200)).stopAndFlush();
    sink.events.add("hook returned");
    pipelineThread.join(Duration.ofSeconds(10));

    assertEquals(List.of("final write finished", "hook returned"), sink.events);
  }

  private static Node<OperatorCommand> node(String id, OperatorCommand command) {
    return Node.<OperatorCommand>builder().id(id).nodeContent(command).build();
  }

  private static OperatorCommand sample() {
    ScalarCommand sample =
        (ScalarCommand)
            new SampleCommandFactory()
                .createCommand(
                    "sample",
                    JobContext.builder()
                        .metricTags(Map.of(METRIC_TAG_SERVICE, "test", METRIC_TAG_ENV, "test"))
                        .build());
    sample.parseAndValidateArg(Map.of("rules", List.of(Map.of("sampleRate", 10))));
    return sample;
  }

  /** A sink whose writes, once blocked, wait until the test releases them. */
  private static class BlockingFinalWriteSink extends CapturingSinkCommand {
    final List<String> events = new CopyOnWriteArrayList<>();
    final CountDownLatch writing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    volatile boolean blockWrites;

    BlockingFinalWriteSink() {
      super("sink", null);
    }

    @Override
    public SinkResult writeToSink(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      if (blockWrites) {
        writing.countDown();
        try {
          release.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return super.writeToSink(events, callingUser, context);
    }
  }

  @Test
  void stoppedPipeline_flushesOnItsOwnThread() {
    when(source.requestStop())
        .thenAnswer(
            invocation -> {
              hook.pipelineFinished();
              return true;
            });

    hook.stopAndFlush();

    verify(runner, never()).terminate();
  }

  @Test
  void pipelineNotStoppingInTime_isFlushedByTheHook() {
    when(source.requestStop()).thenReturn(true);

    hook.stopAndFlush();

    verify(runner).terminate();
  }

  @Test
  void unstoppableSource_isFlushedByTheHookWithoutWaiting() {
    when(source.requestStop()).thenReturn(false);
    ShutdownFlushHook slowHook = new ShutdownFlushHook(source, runner, Duration.ofHours(1));

    slowHook.stopAndFlush();

    verify(runner).terminate();
  }

  @Test
  void sourceFailingToStop_isFlushedByTheHook() {
    when(source.requestStop()).thenThrow(new IllegalStateException("closed"));

    hook.stopAndFlush();

    verify(runner).terminate();
  }

  @Test
  void interruptedWait_isFlushedByTheHookAndKeepsTheInterrupt() {
    when(source.requestStop()).thenReturn(true);
    Thread.currentThread().interrupt();

    hook.stopAndFlush();

    assertTrue(Thread.interrupted());
    verify(runner).terminate();
  }

  @Test
  void install_registersTheHookAndFinishingRemovesIt() {
    Runtime runtime = mock(Runtime.class);
    ShutdownFlushHook installedHook =
        new ShutdownFlushHook(source, runner, Duration.ofMillis(200), runtime);

    installedHook.install();
    installedHook.pipelineFinished();

    verify(runtime).addShutdownHook(any(Thread.class));
    verify(runtime).removeShutdownHook(any(Thread.class));
  }

  @Test
  void pipelineFinishingDuringShutdown_letsTheRunningHookReturn() {
    Runtime runtime = mock(Runtime.class);
    when(runtime.removeShutdownHook(any(Thread.class)))
        .thenThrow(new IllegalStateException("Shutdown in progress"));
    ShutdownFlushHook runningHook =
        new ShutdownFlushHook(source, runner, Duration.ofMillis(200), runtime);

    runningHook.pipelineFinished();
    runningHook.stopAndFlush();

    verify(source, never()).requestStop();
    verify(runner, never()).terminate();
  }

  @Test
  void finishedPipeline_isLeftAlone() {
    hook.pipelineFinished();

    hook.stopAndFlush();

    verify(source, never()).requestStop();
    verify(runner, never()).terminate();
  }
}
