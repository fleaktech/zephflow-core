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

import static io.fleak.zephflow.lib.utils.JsonUtils.fromJsonString;
import static org.junit.jupiter.api.Assertions.*;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.noop.NoopConfigParser;
import io.fleak.zephflow.lib.commands.noop.NoopConfigValidator;
import io.fleak.zephflow.lib.commands.sink.ChronicleStoreForward;
import io.fleak.zephflow.lib.commands.sink.SinkExecutionContext;
import io.fleak.zephflow.lib.commands.sink.SinkStoreForward;
import io.fleak.zephflow.lib.commands.source.*;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition.DagNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class DrainedRunTest {

  @TempDir Path dir;

  @ParameterizedTest
  @EnumSource(names = {"GRID_STANDARD", "GRID_COMPILED"})
  void aDrainRequestEndsTheRunAsDrained(GeneratedCodeProbe.Mode mode) throws Exception {
    Path ready = dir.resolve("ready");
    Path sinkFile = dir.resolve("sink.jsonl");
    Path statsFile = dir.resolve("stats.json");
    Path controlFile = dir.resolve("control");
    var source = new SigtermFlushTest.EndlessSource("s", ready);
    var sink = new SigtermFlushTest.FileSink("k", sinkFile);
    var run = runAsync(mode, executor(source, sink), statsFile, controlFile, true);
    try {
      awaitRunning(run, () -> Files.exists(ready));
      assertEquals(
          true, fromJsonString(Files.readString(statsFile), Map.class).get("supportsDrain"));
      Files.writeString(controlFile, "drain");
      assertTrue(run.get(30, TimeUnit.SECONDS));
      assertEquals(3, Files.readAllLines(sinkFile).size());
    } finally {
      stopIfRunning(source, run);
    }
  }

  @ParameterizedTest
  @EnumSource(names = {"GRID_STANDARD", "GRID_COMPILED"})
  void anIdleRunDoesNotDrainBeforeASinkBacklogFromAPreviousRunIsDelivered(
      GeneratedCodeProbe.Mode mode) throws Exception {
    Path store = Files.createDirectories(dir.resolve("store"));
    ChronicleStoreForward previousRun = storeForward(store, () -> {});
    try {
      previousRun.start(
          records -> {
            throw new IOException("sink down");
          });
      previousRun.offer(List.of(event("a"), event("b"), event("c")));
      await(previousRun::isBuffering);
    } finally {
      previousRun.close();
    }

    Path ready = dir.resolve("ready");
    Path controlFile = dir.resolve("control");
    CountDownLatch sinkUp = new CountDownLatch(1);
    List<RecordFleakData> replayed = new CopyOnWriteArrayList<>();
    var source = new QueueSource(ready);
    var sink =
        new BacklogSink(
            "k",
            store,
            source::observedPendingSink,
            records -> {
              sinkUp.await();
              replayed.addAll(records);
            });
    var run = runAsync(mode, executor(source, sink), null, controlFile, false);
    try {
      awaitRunning(run, () -> Files.exists(ready));
      Files.writeString(controlFile, "drain");
      source.awaitPendingDrain(run, sink);
      sinkUp.countDown();
      assertTrue(run.get(30, TimeUnit.SECONDS));
      assertEquals(
          List.of("a", "b", "c"), replayed.stream().map(r -> r.unwrap().get("v")).toList());
    } finally {
      sinkUp.countDown();
      stopIfRunning(source, run);
    }
  }

  @ParameterizedTest
  @EnumSource(names = {"GRID_STANDARD", "GRID_COMPILED"})
  void aSinkThatCannotStartYetNeitherFailsTheRunNorLetsItDrain(GeneratedCodeProbe.Mode mode)
      throws Exception {
    Path ready = dir.resolve("ready");
    Path sinkFile = dir.resolve("sink.jsonl");
    Path statsFile = dir.resolve("stats.json");
    Path controlFile = dir.resolve("control");
    AtomicBoolean sinkReachable = new AtomicBoolean();
    var source = new QueueSource(ready);
    var sink =
        new SigtermFlushTest.FileSink("k", sinkFile) {
          @Override
          public boolean isInitialized() {
            boolean initialized = super.isInitialized();
            if (!initialized) source.observedPendingSink();
            return initialized;
          }

          @Override
          protected ExecutionContext createExecutionContext(
              MetricClientProvider metricClientProvider,
              JobContext jobContext,
              CommandConfig commandConfig,
              String nodeId) {
            if (!sinkReachable.get()) {
              throw new IllegalStateException("sink unreachable");
            }
            return super.createExecutionContext(
                metricClientProvider, jobContext, commandConfig, nodeId);
          }
        };
    var run = runAsync(mode, executor(source, sink), statsFile, controlFile, true);
    try {
      awaitRunning(run, () -> Files.exists(ready));
      assertEquals(
          "PENDING", fromJsonString(Files.readString(statsFile), Map.class).get("bufferState"));

      Files.writeString(controlFile, "drain");
      source.awaitPendingDrain(run, sink);

      Files.writeString(controlFile, "resume");
      sinkReachable.set(true);
      source.input.add(event("a"));
      // The sink creates the file before it writes the line
      awaitRunning(run, () -> !linesOf(sinkFile).isEmpty());
      assertEquals(List.of("{\"v\":\"a\"}"), linesOf(sinkFile));

      Files.writeString(controlFile, "drain");
      assertTrue(run.get(30, TimeUnit.SECONDS));
    } finally {
      stopIfRunning(source, run);
    }
  }

  private static void stopIfRunning(SourceCommand source, CompletableFuture<Boolean> run)
      throws Exception {
    if (!run.isDone()) {
      source.requestStop();
      run.get(30, TimeUnit.SECONDS);
    }
  }

  private static void awaitRunning(CompletableFuture<Boolean> run, BooleanSupplier condition)
      throws Exception {
    await(() -> run.isDone() || condition.getAsBoolean());
    if (run.isDone()) fail("Run ended early, drained=" + run.get());
  }

  private static CompletableFuture<Boolean> runAsync(
      GeneratedCodeProbe.Mode mode,
      DagExecutor executor,
      Path statsFile,
      Path controlFile,
      boolean expectsInput) {
    return CompletableFuture.supplyAsync(
        () -> {
          try {
            return mode.execute(executor, statsFile, controlFile, expectsInput);
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out");
      Thread.sleep(20);
    }
  }

  private static List<String> linesOf(Path file) {
    try {
      return Files.exists(file) ? Files.readAllLines(file) : List.of();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static RecordFleakData event(String value) {
    return (RecordFleakData) FleakData.wrap(Map.of("v", value));
  }

  private static ChronicleStoreForward storeForward(Path store, Runnable onBuffering) {
    return new ChronicleStoreForward(
        new ChronicleStoreForward.Config(store, 1_000_000, 50, 10, "k"),
        t -> t instanceof IOException,
        null,
        null,
        null) {
      @Override
      public boolean isBuffering() {
        boolean buffering = super.isBuffering();
        if (buffering) onBuffering.run();
        return buffering;
      }
    };
  }

  private static DagExecutor executor(SourceCommand source, ScalarSinkCommand sink) {
    Map<String, CommandFactory> factories =
        Map.of(
            "src", SigtermFlushTest.factory(CommandType.SOURCE, ignored -> source),
            "sink", SigtermFlushTest.factory(CommandType.SINK, ignored -> sink));
    AdjacencyListDagDefinition dag =
        AdjacencyListDagDefinition.builder()
            .jobContext(JobContext.builder().build())
            .dag(
                List.of(
                    DagNode.builder().id("s").commandName("src").outputs(List.of("k")).build(),
                    DagNode.builder().id("k").commandName("sink").outputs(List.of()).build()))
            .build();
    JobConfig jobConfig =
        JobConfig.builder()
            .dagDefinition(dag)
            .jobId("drain_job")
            .environment("test_env")
            .service("test_service")
            .build();
    return DagExecutor.createDagExecutor(
        jobConfig, factories, new MetricClientProvider.NoopMetricClientProvider());
  }

  /** Emits whatever is queued in {@code input}, one record per fetch. */
  static class QueueSource extends SimpleSourceCommand<RecordFleakData> {
    private final Path ready;
    private final Queue<RecordFleakData> input = new ConcurrentLinkedQueue<>();
    private volatile Thread pausedController;
    private boolean pendingSeen; // Accessed only by the controller.
    private volatile boolean polledAfterPending;

    QueueSource(Path ready) {
      super("s", JobContext.builder().build(), new NoopConfigParser(), new NoopConfigValidator());
      this.ready = ready;
    }

    @Override
    public boolean isPaused() {
      boolean paused = super.isPaused();
      if (paused) {
        pausedController = Thread.currentThread();
        if (pendingSeen) polledAfterPending = true;
      }
      return paused;
    }

    void observedPendingSink() {
      // Ignore the independent stats writer and test thread. Only count the controller's
      // read of the held backlog or unavailable sink after it saw this source paused.
      if (Thread.currentThread() == pausedController) pendingSeen = true;
    }

    void awaitPendingDrain(CompletableFuture<Boolean> run, ScalarSinkCommand sink)
        throws Exception {
      // Wait until the controller polls again, so the pending check has returned.
      awaitRunning(run, () -> polledAfterPending);
      assertEquals(RunStats.BufferState.PENDING, RunStats.bufferState(List.of(sink), true));
      assertFalse(run.isDone());
    }

    @Override
    public SourceType sourceType() {
      return SourceType.STREAMING;
    }

    @Override
    public String commandName() {
      return "src";
    }

    @Override
    protected SourceExecutionContext<RecordFleakData> createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      Fetcher<RecordFleakData> fetcher =
          new Fetcher<>() {
            @Override
            public List<RecordFleakData> fetch() {
              RecordFleakData next = input.poll();
              if (next != null) {
                return List.of(next);
              }
              try {
                Files.writeString(ready, "");
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
              return List.of();
            }

            @Override
            public void close() {}
          };
      return new SourceExecutionContext<>(
          fetcher,
          (sourceRecord, config) -> ConvertedResult.success(List.of(sourceRecord), sourceRecord),
          sourceRecord -> null,
          metricClientProvider.counter("input_event_size_count", Map.of()),
          metricClientProvider.counter("input_event_count", Map.of()),
          metricClientProvider.counter("input_deser_err_count", Map.of()),
          null);
    }
  }

  /**
   * A sink whose store-and-forward buffer resumes whatever an earlier run left in {@code store}.
   */
  static class BacklogSink extends ScalarSinkCommand {
    private final Path store;
    private final Runnable onBuffering;
    private final SinkStoreForward.ReplayTarget replay;

    BacklogSink(
        String nodeId, Path store, Runnable onBuffering, SinkStoreForward.ReplayTarget replay) {
      super(
          nodeId, JobContext.builder().build(), new NoopConfigParser(), new NoopConfigValidator());
      this.store = store;
      this.onBuffering = onBuffering;
      this.replay = replay;
    }

    @Override
    public String commandName() {
      return "sink";
    }

    @Override
    protected ExecutionContext createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      ChronicleStoreForward storeForward = storeForward(store, onBuffering);
      storeForward.start(replay);
      return new SinkExecutionContext<>(null, null, storeForward, null, null, null, null, null);
    }

    @Override
    public SinkResult writeToSink(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      return new SinkResult(events.size(), events.size(), List.of());
    }
  }
}
