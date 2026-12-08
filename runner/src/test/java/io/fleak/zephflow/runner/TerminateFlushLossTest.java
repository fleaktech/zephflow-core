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
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.ScalarCommand;
import io.fleak.zephflow.api.ScalarSinkCommand;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sample.SampleCommandFactory;
import io.fleak.zephflow.lib.commands.sink.AbstractBufferedFlusher;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.SinkExecutionContext;
import io.fleak.zephflow.lib.commands.sink.SinkStoreForward;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.Test;

/**
 * The output a stateful node emits at termination belongs to inputs the source has committed, so
 * output that does not reach its sink is lost. It is counted as errors and logged with the node and
 * the record count, and the other nodes' final output is still delivered.
 */
class TerminateFlushLossTest {

  private static final NoSourceDagRunner.DagRunConfig RUN_CONFIG =
      new NoSourceDagRunner.DagRunConfig(true, false);

  record Outcome(
      List<Long> errorCounts, List<String> errorLogs, List<RecordFleakData> deliveredElsewhere) {}

  @Test
  void outputAFinalFlushCannotDeliverIsCountedAndLoggedAndOtherNodesStillFlush() {
    List<Long> errorCounts = new CopyOnWriteArrayList<>();
    DagRunCounters counters = mock(DagRunCounters.class);
    doAnswer(
            invocation -> {
              errorCounts.add(invocation.getArgument(0));
              return null;
            })
        .when(counters)
        .increaseErrorEventCounter(anyLong(), any());
    CapturingSinkCommand deliveredSink = new CapturingSinkCommand("delivered", null);
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            List.of(
                Edge.builder().from("source").to("lostSample").build(),
                Edge.builder().from("source").to("deliveredSample").build()),
            new Dag<>(
                List.of(
                    node("lostSample", sample("lostSample")),
                    node("failing", new FailingSinkCommand("failing")),
                    node("alsoFailing", new FailingSinkCommand("alsoFailing")),
                    node("deliveredSample", sample("deliveredSample")),
                    node("delivered", deliveredSink)),
                List.of(
                    Edge.builder().from("lostSample").to("failing").build(),
                    Edge.builder().from("lostSample").to("alsoFailing").build(),
                    Edge.builder().from("deliveredSample").to("delivered").build())),
            new MetricClientProvider.NoopMetricClientProvider(),
            counters,
            false);
    runner.run(List.of(event("a"), event("a"), event("a")), "user", RUN_CONFIG);
    errorCounts.clear();

    List<String> errorLogs;
    try (ErrorLogCapture logs = new ErrorLogCapture()) {
      runner.terminate();
      errorLogs = logs.messages;
    }

    assertEquals(
        new Outcome(
            List.of(1L, 1L),
            List.of(
                "Final flush at termination lost output of node lostSample (records emitted: 1,"
                    + " failed: 2) at nodes failing (1), alsoFailing (1): database down"),
            List.of(sampled("a", 3))),
        new Outcome(errorCounts, errorLogs, deliveredSink.captured));
  }

  @Test
  void sinksArePreparedForTerminationBeforeTheFinalFlush() {
    TerminationAwareSink sink = new TerminationAwareSink();
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            List.of(Edge.builder().from("source").to("sample").build()),
            new Dag<>(
                List.of(node("sample", sample("sample")), node("sink", sink)),
                List.of(Edge.builder().from("sample").to("sink").build())),
            new MetricClientProvider.NoopMetricClientProvider(),
            DagRunCounters.createPipelineCounters(
                new MetricClientProvider.NoopMetricClientProvider(), Map.of()),
            false);
    runner.run(List.of(event("a")), "user", RUN_CONFIG);

    runner.terminate();

    assertEquals(List.of(false, true), sink.boundedAtEachWrite);
  }

  record DownDestinationOutcome(List<Long> errorCounts, List<String> errorLogs, int sendAttempts) {}

  @Test
  void aBufferedSinkGivesUpOnADownDestinationDuringTheFinalFlush() {
    List<Long> errorCounts = new CopyOnWriteArrayList<>();
    DagRunCounters counters = mock(DagRunCounters.class);
    doAnswer(
            invocation -> {
              errorCounts.add(invocation.getArgument(0));
              return null;
            })
        .when(counters)
        .increaseErrorEventCounter(anyLong(), any());
    DownDestinationFlusher flusher = new DownDestinationFlusher(1);
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            List.of(Edge.builder().from("source").to("sample").build()),
            new Dag<>(
                List.of(node("sample", sample("sample")), node("down", new BufferedSink(flusher))),
                List.of(Edge.builder().from("sample").to("down").build())),
            new MetricClientProvider.NoopMetricClientProvider(),
            counters,
            false);
    runner.run(List.of(event("a"), event("a")), "user", RUN_CONFIG);
    errorCounts.clear();

    List<String> errorLogs;
    try (ErrorLogCapture logs = new ErrorLogCapture()) {
      assertTimeoutPreemptively(Duration.ofSeconds(10), runner::terminate);
      errorLogs = logs.messages;
    }

    assertEquals(
        new DownDestinationOutcome(
            List.of(1L),
            List.of(
                "Final flush at termination lost output of node sample (records emitted: 1, failed:"
                    + " 1) at nodes down (1): Write failed: destination down"),
            2),
        new DownDestinationOutcome(errorCounts, errorLogs, flusher.sendAttempts.get()));
  }

  @Test
  void terminateStopsABatchThatIsRetryingADownDestination() throws Exception {
    DownDestinationFlusher flusher = new DownDestinationFlusher(60_000);
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            List.of(
                Edge.builder().from("source").to("sample").build(),
                Edge.builder().from("source").to("down").build()),
            new Dag<>(
                List.of(node("sample", sample("sample")), node("down", new BufferedSink(flusher))),
                List.of()),
            new MetricClientProvider.NoopMetricClientProvider(),
            mock(DagRunCounters.class),
            false);
    ExecutorService batchThread = Executors.newSingleThreadExecutor();
    try {
      Future<?> batch =
          batchThread.submit(() -> runner.run(List.of(event("a")), "user", RUN_CONFIG));
      assertTrue(flusher.firstAttempt.await(10, TimeUnit.SECONDS), "the batch never sent");

      assertTimeoutPreemptively(Duration.ofSeconds(10), runner::terminate);

      batch.get(10, TimeUnit.SECONDS);
    } finally {
      batchThread.shutdownNow();
    }
  }

  @Test
  void aSinkFailingToPrepareForTerminationDoesNotStopTheOthersOrTheClose() {
    ThrowingPrepareSink throwingSink = new ThrowingPrepareSink();
    TerminationAwareSink preparedSink = new TerminationAwareSink();
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            List.of(Edge.builder().from("source").to("sample").build()),
            new Dag<>(
                List.of(
                    node("sample", sample("sample")),
                    node("throwing", throwingSink),
                    node("sink", preparedSink)),
                List.of(
                    Edge.builder().from("sample").to("throwing").build(),
                    Edge.builder().from("sample").to("sink").build())),
            new MetricClientProvider.NoopMetricClientProvider(),
            mock(DagRunCounters.class),
            false);
    runner.run(List.of(event("a")), "user", RUN_CONFIG);

    runner.terminate();

    assertEquals(
        List.of(false, false, List.of(false, true)),
        List.of(
            throwingSink.isInitialized(),
            preparedSink.isInitialized(),
            preparedSink.boundedAtEachWrite));
  }

  private static RecordFleakData event(String host) {
    return (RecordFleakData) FleakData.wrap(Map.of("host", host));
  }

  private static RecordFleakData sampled(String host, int groupSize) {
    return event(host).copyAndMerge(Map.of("__sampled__", FleakData.wrap(groupSize)));
  }

  private static OperatorCommand sample(String nodeId) {
    ScalarCommand sample =
        (ScalarCommand)
            new SampleCommandFactory()
                .createCommand(
                    nodeId,
                    JobContext.builder()
                        .metricTags(Map.of(METRIC_TAG_SERVICE, "test", METRIC_TAG_ENV, "test"))
                        .build());
    sample.parseAndValidateArg(Map.of("rules", List.of(Map.of("sampleRate", 10))));
    return sample;
  }

  private static Node<OperatorCommand> node(String id, OperatorCommand command) {
    return Node.<OperatorCommand>builder().id(id).nodeContent(command).build();
  }

  static class FailingSinkCommand extends ScalarSinkCommand {

    FailingSinkCommand(String nodeId) {
      super(nodeId, null, null, null);
    }

    @Override
    public String commandName() {
      return "failingsink";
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
    public SinkResult writeToSink(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      return new SinkResult(
          events.size(),
          0,
          events.stream().map(event -> new ErrorOutput(event, "database down")).toList());
    }
  }

  private static class TerminationAwareSink extends CapturingSinkCommand {
    final List<Boolean> boundedAtEachWrite = new CopyOnWriteArrayList<>();
    private volatile boolean bounded;

    TerminationAwareSink() {
      super("sink", null);
    }

    @Override
    public void prepareForTermination() {
      bounded = true;
    }

    @Override
    public SinkResult writeToSink(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      boundedAtEachWrite.add(bounded);
      return super.writeToSink(events, callingUser, context);
    }
  }

  private static class ThrowingPrepareSink extends CapturingSinkCommand {
    ThrowingPrepareSink() {
      super("throwing", null);
    }

    @Override
    public void prepareForTermination() {
      throw new IllegalStateException("cannot prepare");
    }
  }

  /** A destination that is down: every send fails with an error the sink retries. */
  private static class DownDestinationFlusher extends AbstractBufferedFlusher<RecordFleakData> {
    final AtomicInteger sendAttempts = new AtomicInteger();
    final CountDownLatch firstAttempt = new CountDownLatch(1);
    private final long retryDelayMillis;

    DownDestinationFlusher(long retryDelayMillis) {
      super(
          null,
          null,
          "down",
          new MetricClientProvider.NoopMetricClientProvider().counter("output", Map.of()),
          new MetricClientProvider.NoopMetricClientProvider().counter("size", Map.of()),
          new MetricClientProvider.NoopMetricClientProvider().counter("errors", Map.of()));
      enableStoreForward(SinkStoreForward.noop(), failure -> true);
      this.retryDelayMillis = retryDelayMillis;
    }

    @Override
    protected int getBatchSize() {
      return 1;
    }

    @Override
    protected long retryDelayMillis(int attempt) {
      return retryDelayMillis;
    }

    @Override
    protected SimpleSinkCommand.FlushResult doFlush(
        List<Pair<RecordFleakData, RecordFleakData>> batch) throws IOException {
      sendAttempts.incrementAndGet();
      firstAttempt.countDown();
      throw new IOException("destination down");
    }

    @Override
    protected void ensureCanWriteRecord(RecordFleakData record) {}

    @Override
    public void close() {
      stopFlushTimer();
    }
  }

  private static class BufferedSink extends SimpleSinkCommand<RecordFleakData> {
    private final DownDestinationFlusher flusher;

    BufferedSink(DownDestinationFlusher flusher) {
      super(
          "down",
          JobContext.builder()
              .otherProperties(new HashMap<>())
              .metricTags(Map.of(METRIC_TAG_SERVICE, "test", METRIC_TAG_ENV, "test"))
              .build(),
          null,
          null);
      this.flusher = flusher;
    }

    @Override
    protected int batchSize() {
      return 1;
    }

    @Override
    public String commandName() {
      return "downsink";
    }

    @Override
    protected ExecutionContext createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      return new SinkExecutionContext<>(
          flusher,
          (event, timestamp) -> event,
          metricClientProvider.counter("input", Map.of()),
          metricClientProvider.counter("error", Map.of()),
          metricClientProvider.counter("output", Map.of()),
          metricClientProvider.counter("size", Map.of()),
          metricClientProvider.counter("sinkError", Map.of()));
    }
  }

  static class ErrorLogCapture implements AutoCloseable {
    final List<String> messages = new CopyOnWriteArrayList<>();
    private final Logger logger = (Logger) LogManager.getLogger(NoSourceDagRunner.class);
    private final AbstractAppender appender =
        new AbstractAppender(
            "terminate-flush-loss",
            null,
            PatternLayout.createDefaultLayout(),
            false,
            Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            if (event.getLevel() == Level.ERROR) {
              messages.add(event.getMessage().getFormattedMessage());
            }
          }
        };

    ErrorLogCapture() {
      appender.start();
      logger.addAppender(appender);
    }

    @Override
    public void close() {
      logger.removeAppender(appender);
      appender.stop();
    }
  }
}
