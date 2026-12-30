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

import static io.fleak.zephflow.runner.RunnerTestKit.SOURCE;
import static io.fleak.zephflow.runner.RunnerTestKit.USER;
import static io.fleak.zephflow.runner.RunnerTestKit.edge;
import static io.fleak.zephflow.runner.RunnerTestKit.event;
import static io.fleak.zephflow.runner.RunnerTestKit.node;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.DeliveryNotConfirmedException;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.noop.NoopConfigParser;
import io.fleak.zephflow.lib.commands.noop.NoopConfigValidator;
import io.fleak.zephflow.lib.commands.sample.SampleCommandFactory;
import io.fleak.zephflow.lib.commands.source.BatchCommitStrategy;
import io.fleak.zephflow.lib.commands.source.CommitStrategy;
import io.fleak.zephflow.lib.commands.source.ConvertedResult;
import io.fleak.zephflow.lib.commands.source.Fetcher;
import io.fleak.zephflow.lib.commands.source.NoCommitStrategy;
import io.fleak.zephflow.lib.commands.source.SimpleSourceCommand;
import io.fleak.zephflow.lib.commands.source.SourceExecutionContext;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import io.fleak.zephflow.runner.dag.Dag;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Every way a run ends, next to a sink that answers at once, slowly or never: what a sample and a
 * window still hold is delivered, and the sampled record its sink rejects is dead-lettered.
 */
@Timeout(60)
class EndOfRunTest {

  private static final String HELD = "held";

  enum End {
    INPUT_ENDS,
    DRAIN,
    SIGTERM,
    FETCH_FAILS,
    COMMIT_FAILS
  }

  enum Neighbor {
    HEALTHY,
    SLOW,
    DEAD
  }

  @TempDir Path dir;

  private BufferingTestSink neighbor;
  private final BufferingTestSink sampled = new BufferingTestSink(100, HELD);
  private final BufferingTestSink windowed = new BufferingTestSink(100);
  private final List<String> deadLetters = new CopyOnWriteArrayList<>();
  private final CountDownLatch inputEnds = new CountDownLatch(1);
  private volatile End end;

  /**
   * A drain next to a dead sink is missing: its buffer never empties, so the source is not stopped
   * until a SIGTERM.
   */
  @ParameterizedTest
  @CsvSource({
    "INPUT_ENDS,HEALTHY",
    "INPUT_ENDS,SLOW",
    "INPUT_ENDS,DEAD",
    "DRAIN,HEALTHY",
    "DRAIN,SLOW",
    "SIGTERM,HEALTHY",
    "SIGTERM,SLOW",
    "SIGTERM,DEAD",
    "FETCH_FAILS,HEALTHY",
    "FETCH_FAILS,SLOW",
    "FETCH_FAILS,DEAD",
    "COMMIT_FAILS,HEALTHY",
    "COMMIT_FAILS,SLOW",
    "COMMIT_FAILS,DEAD"
  })
  void heldOutputIsDeliveredWhateverTheNeighborDoes(End end, Neighbor neighborKind)
      throws Exception {
    this.end = end;
    // The test sink has no flush timer, and a drain waits until the buffers are empty
    neighbor = new BufferingTestSink(end == End.DRAIN ? 1 : 100);
    if (neighborKind != Neighbor.HEALTHY) {
      neighbor.destinationAnswers = new CountDownLatch(1);
    }
    if (neighborKind == Neighbor.SLOW) {
      Thread.ofPlatform().daemon().start(this::answerASecondAfterTheWrite);
    }
    NoSourceDagRunner runner = runner();
    TestSource source = new TestSource(end == End.COMMIT_FAILS);
    source.parseAndValidateArg(Map.of());
    source.initialize(new MetricClientProvider.NoopMetricClientProvider());
    ShutdownFlushHook hook =
        new ShutdownFlushHook(source, runner, ShutdownFlushHook.DEFAULT_TIMEOUT);
    Thread run =
        Thread.ofPlatform()
            .daemon()
            .start(
                () -> {
                  try {
                    source.execute(USER, acceptor(runner));
                  } catch (Exception e) {
                    // The end under test
                  } finally {
                    hook.pipelineFinished();
                  }
                });
    await(() -> source.fetches >= 2 || neighbor.sending.getCount() == 0);

    long ended = System.nanoTime();
    end(source, runner, hook);
    boolean onTheDeadline = neighborKind == Neighbor.DEAD && end != End.SIGTERM;
    if (onTheDeadline && end == End.COMMIT_FAILS) {
      // The commit waits for the dead sink until the process is stopped
      hook.stopAndFlush();
    } else if (onTheDeadline) {
      // Once the source has stopped waiting; the default deadline is two minutes away
      await(runner::isTerminated);
      runner.prepareForTermination(Instant.now().plusMillis(500));
    }
    assertTrue(run.join(Duration.ofSeconds(20)), "the run does not end");
    Duration took = Duration.ofNanos(System.nanoTime() - ended);

    assertEquals(List.of(List.of(HELD)), sampled.sent, "the sampled record");
    assertEquals(List.of(List.of(HELD)), windowed.sent, "the window");
    if (neighborKind != Neighbor.DEAD) {
      assertEquals(List.of(List.of(HELD)), neighbor.sent, "the neighbor's records");
      assertFalse(neighbor.closedWhileSending.get());
    }
    if (end == End.SIGTERM || end == End.COMMIT_FAILS && neighborKind == Neighbor.DEAD) {
      // A buffered sink gives up on a batch that fails once the stop has begun
      assertEquals(List.of(), deadLetters);
      assertTrue(took.compareTo(ShutdownFlushHook.GRID_KILL_AFTER) < 0, took::toString);
    } else {
      assertEquals(List.of(HELD), deadLetters);
    }
  }

  private void end(TestSource source, NoSourceDagRunner runner, ShutdownFlushHook hook)
      throws Exception {
    inputEnds.countDown();
    if (end == End.SIGTERM) {
      hook.stopAndFlush();
    }
    if (end == End.DRAIN) {
      Path controlFile = Files.writeString(dir.resolve("control"), DrainControl.DRAIN);
      try (DrainControl drain =
          new DrainControl(
              controlFile,
              source,
              () -> RunStats.bufferState(List.of(neighbor, sampled, windowed), true))) {
        await(
            () -> {
              drain.poll();
              return drain.state() == RunStats.DrainState.DRAINED;
            });
      }
    }
  }

  private void answerASecondAfterTheWrite() {
    try {
      neighbor.sending.await();
      Thread.sleep(1000);
    } catch (InterruptedException e) {
      return;
    }
    neighbor.destinationAnswers.countDown();
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out");
      Thread.sleep(5);
    }
  }

  private NoSourceDagRunner runner() {
    OperatorCommand sample =
        new SampleCommandFactory()
            .createCommand(
                "sample",
                JobContext.builder().metricTags(Map.of("service", "s", "env", "test")).build());
    sample.parseAndValidateArg(Map.of("rules", List.of(Map.of("sampleRate", 10))));
    MetricClientProvider metrics = new MetricClientProvider.NoopMetricClientProvider();
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            List.of(edge(SOURCE, "neighbor"), edge(SOURCE, "sample"), edge(SOURCE, "window")),
            new Dag<>(
                List.of(
                    node("neighbor", neighbor),
                    node("sample", sample),
                    node("sampled", sampled),
                    node(
                        "window", new WindowCountCommand("window", Long.MAX_VALUE, Long.MAX_VALUE)),
                    node("windowed", windowed)),
                List.of(edge("sample", "sampled"), edge("window", "windowed"))),
            metrics,
            DagRunCounters.createPipelineCounters(metrics, Map.of()),
            true);
    runner.deferDeliveryConfirmation();
    return runner;
  }

  /** As the executor's, with a commit that fails once the sinks have confirmed. */
  private SourceEventAcceptor acceptor(NoSourceDagRunner runner) {
    return new SourceEventAcceptor() {
      @Override
      public void accept(List<RecordFleakData> records) {
        runner.run(records, USER, new NoSourceDagRunner.DagRunConfig(true, false));
      }

      @Override
      public void beforeCommit() {
        runner.awaitDeliveryConfirmation();
      }

      @Override
      public DeliveryCheck markDelivery() {
        DeliveryCheck delivery = runner.markDelivery();
        return new DeliveryCheck() {
          @Override
          public boolean isDelivered() {
            return false;
          }

          @Override
          public void awaitDelivered() throws Exception {
            delivery.awaitDelivered();
            throw new DeliveryNotConfirmedException("sink", new IllegalStateException("not acked"));
          }
        };
      }

      @Override
      public List<RejectedInput> takeRejectedInputs() {
        return runner.takeRejectedInputs();
      }

      @Override
      public List<RejectedInput> takeKnownRejectedInputs() {
        return runner.takeKnownRejectedInputs();
      }

      @Override
      public boolean holdsRecords() {
        return runner.holdsRecords();
      }

      @Override
      public Future<?> finishWrites() {
        return runner.finishWrites(USER);
      }

      @Override
      public void terminate() {
        runner.terminate();
      }
    };
  }

  private DlqWriter dlq() {
    DlqWriter dlq = mock(DlqWriter.class);
    doAnswer(
            call -> {
              SerializedEvent event = call.getArgument(1);
              return deadLetters.add(new String(event.value(), StandardCharsets.UTF_8));
            })
        .when(dlq)
        .writeToDlq(anyLong(), any(), any(), any());
    return dlq;
  }

  /** Hands over one record, then waits for the end under test. */
  private final class TestSource extends SimpleSourceCommand<String> {
    private final boolean commits;
    volatile int fetches;

    TestSource(boolean commits) {
      super(
          SOURCE, JobContext.builder().build(), new NoopConfigParser(), new NoopConfigValidator());
      this.commits = commits;
    }

    @Override
    public SourceType sourceType() {
      return SourceType.STREAMING;
    }

    @Override
    public String commandName() {
      return "testsource";
    }

    @Override
    protected SourceExecutionContext<String> createExecutionContext(
        MetricClientProvider metrics, JobContext jobContext, CommandConfig config, String nodeId) {
      return new SourceExecutionContext<>(
          new TestFetcher(),
          (text, context) -> ConvertedResult.success(List.of(event(text)), text),
          text -> new SerializedEvent(null, text.getBytes(StandardCharsets.UTF_8), null),
          null,
          null,
          null,
          dlq());
    }

    private final class TestFetcher implements Fetcher<String> {
      @Override
      public List<String> fetch() {
        if (fetches++ == 0) {
          return List.of(HELD);
        }
        if (end == End.DRAIN || end == End.SIGTERM) {
          return List.of();
        }
        try {
          assertTrue(inputEnds.await(20, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
          throw new IllegalStateException(e);
        }
        if (end == End.FETCH_FAILS) {
          throw new IllegalStateException("fetch failed");
        }
        return List.of();
      }

      @Override
      public boolean isExhausted() {
        return fetches > 1 && (end == End.INPUT_ENDS || end == End.COMMIT_FAILS);
      }

      @Override
      public CommitStrategy commitStrategy() {
        return commits ? BatchCommitStrategy.ofBatchSize(1) : NoCommitStrategy.INSTANCE;
      }

      @Override
      public Committer committer() {
        return commits
            ? new PositionCommitter() {
              @Override
              public Position positionThrough(int handledRecords) {
                return () -> {};
              }

              @Override
              public void commit() {}
            }
            : null;
      }

      @Override
      public void close() {}
    }
  }
}
