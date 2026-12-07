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

import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.ScalarCommand;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sample.SampleCommandFactory;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * terminate() emits a stateful node's pending output and then closes the commands. A record that a
 * concurrent run() hands over in between must not be taken into state that the close then discards:
 * the run must report the pipeline as terminated, so the source reads it again.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class TerminateFlushThenCloseTest {

  private static final Duration WAIT = Duration.ofSeconds(10);
  private static final NoSourceDagRunner.DagRunConfig RUN_CONFIG =
      new NoSourceDagRunner.DagRunConfig(true, false);

  record Outcome(
      boolean commandsClosedAtFirstRelease,
      String lateRunFailure,
      List<RecordFleakData> delivered,
      boolean terminateFinished) {}

  @Test
  void aRecordRunWhileTerminateReleasesThePipelineLockIsReportedAsTerminated() throws Exception {
    CapturingSinkCommand sink = new CapturingSinkCommand("sink", null);
    OperatorCommand sample = sample();
    NoSourceDagRunner runner = sampleToSink(sample, sink);
    runner.run(List.of(event("a"), event("a"), event("a")), "user", RUN_CONFIG);
    PausingLock lock = new PausingLock(() -> !sample.isInitialized() && !sink.isInitialized());
    Field pipelineLock = NoSourceDagRunner.class.getDeclaredField("pipelineLock");
    pipelineLock.setAccessible(true);
    pipelineLock.set(runner, lock);

    Thread terminator = Thread.ofPlatform().daemon().unstarted(runner::terminate);
    lock.pausedThread = terminator;
    terminator.start();
    String lateRunFailure = null;
    boolean terminateFinished;
    try {
      assertTrue(lock.released.await(WAIT.toSeconds(), TimeUnit.SECONDS));
      try {
        runner.run(List.of(event("late")), "user", RUN_CONFIG);
      } catch (RuntimeException e) {
        lateRunFailure = e.getClass().getSimpleName();
      }
    } finally {
      lock.resume.countDown();
      terminateFinished = terminator.join(WAIT);
    }

    assertEquals(
        new Outcome(true, "PipelineTerminatedException", List.of(sampled("a", 3)), true),
        new Outcome(lock.closedAtFirstRelease, lateRunFailure, sink.captured, terminateFinished));
  }

  private static RecordFleakData event(String host) {
    return (RecordFleakData) FleakData.wrap(Map.of("host", host));
  }

  private static RecordFleakData sampled(String host, int groupSize) {
    return event(host).copyAndMerge(Map.of("__sampled__", FleakData.wrap(groupSize)));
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

  private static NoSourceDagRunner sampleToSink(OperatorCommand sample, CapturingSinkCommand sink) {
    return new NoSourceDagRunner(
        List.of(Edge.builder().from("source").to("sample").build()),
        new Dag<>(
            List.of(node("sample", sample), node("sink", sink)),
            List.of(Edge.builder().from("sample").to("sink").build())),
        new MetricClientProvider.NoopMetricClientProvider(),
        DagRunCounters.createPipelineCounters(
            new MetricClientProvider.NoopMetricClientProvider(), Map.of()),
        false);
  }

  private static Node<OperatorCommand> node(String id, OperatorCommand command) {
    return Node.<OperatorCommand>builder().id(id).nodeContent(command).build();
  }

  /**
   * The first time {@link #pausedThread} fully releases the lock, records whether the commands are
   * closed by then and holds that thread until the test lets it go on, so the test can take the
   * lock in between.
   */
  private static class PausingLock extends ReentrantLock {
    final CountDownLatch released = new CountDownLatch(1);
    final CountDownLatch resume = new CountDownLatch(1);
    private final AtomicBoolean paused = new AtomicBoolean();
    private final BooleanSupplier commandsClosed;
    volatile Thread pausedThread;
    volatile boolean closedAtFirstRelease;

    PausingLock(BooleanSupplier commandsClosed) {
      this.commandsClosed = commandsClosed;
    }

    @Override
    public void unlock() {
      super.unlock();
      if (Thread.currentThread() != pausedThread
          || isHeldByCurrentThread()
          || !paused.compareAndSet(false, true)) {
        return;
      }
      closedAtFirstRelease = commandsClosed.getAsBoolean();
      released.countDown();
      try {
        resume.await(WAIT.toSeconds(), TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
