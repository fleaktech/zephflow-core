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
package io.fleak.zephflow.lib.commands.sink;

import static io.fleak.zephflow.lib.utils.JsonUtils.toJsonString;
import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_TAG_ENV;
import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_TAG_SERVICE;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.ScalarSinkCommand.SinkResult;
import io.fleak.zephflow.api.execution.ExecutionHooks;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.commands.sqssink.SqsOutboundMessage;
import io.fleak.zephflow.lib.commands.sqssink.SqsSinkFlusher;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchResultEntry;

class SimpleSinkSpillTest {

  @Test
  void slowSinkSpillsToDiskAndDrainsInTheBackground(@TempDir Path dir) throws Exception {
    RecordingFlusher flusher = new RecordingFlusher(50);
    CountingCounter sinkOutput = new CountingCounter();
    SpillSink sink = new SpillSink(jobContext(dir, "20"), flusher, null, sinkOutput);
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());
    ExecutionContext context = sink.getExecutionContext();

    sink.writeToSink(List.of(record(0)), "user", context);
    CompletableFuture.runAsync(
            () -> sink.writeToSink(List.of(record(1), record(2)), "user", context))
        .get(5, TimeUnit.SECONDS);
    assertEquals(List.of(record(0)), flusher.delivered);

    flusher.laterFlushes.countDown();
    await(() -> flusher.delivered.size() == 3);
    assertEquals(List.of(record(0), record(1), record(2)), flusher.delivered);
    await(() -> sinkOutput.total() == 3);
    sink.terminate();
  }

  @Test
  void initializeAddsADiskBufferWhenSpillIsOn(@TempDir Path dir) throws Exception {
    SpillSink sink = new SpillSink(jobContext(dir, "20"), new RecordingFlusher(0), null, null);
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());

    assertInstanceOf(ChronicleStoreForward.class, storeForward(sink));
    sink.terminate();
  }

  @Test
  @Timeout(30)
  void terminateWhileAddingTheDiskBufferClosesTheSinkOnce(@TempDir Path dir) throws Exception {
    JobContext jobContext = jobContext(dir, "20");
    RecordingFlusher flusher = new RecordingFlusher(0);
    SpillSink sink = new SpillSink(jobContext, flusher, null, null);

    boolean terminateFailed = terminateWhileAddingTheDiskBuffer(sink);
    sink.terminate();

    assertEquals(
        new Termination(false, 1, false, true),
        new Termination(
            terminateFailed,
            flusher.closes.get(),
            sink.isInitialized(),
            spillDirReleased(jobContext)));
  }

  @Test
  @Timeout(30)
  void terminateWhileAddingTheDiskBufferLeavesTheBacklogUnreplayed(@TempDir Path dir)
      throws Exception {
    JobContext jobContext = jobContext(dir, "20");
    leaveBacklog(jobContext, record(0));
    SpillSink sink = new SpillSink(jobContext, new RecordingFlusher(0), null, null);
    List<RecordFleakData> replayed = new CopyOnWriteArrayList<>();
    CountDownLatch replayStarted = new CountDownLatch(1);
    sink.preProcessor =
        (event, ts) -> {
          replayed.add(event);
          replayStarted.countDown();
          return event;
        };
    // Holds a disk buffer that announces itself before it is published until its replay begins.
    AbstractAppender holdUntilReplay =
        new AbstractAppender(
            "hold-until-replay",
            null,
            PatternLayout.createDefaultLayout(),
            false,
            Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            if (event.getMessage().getFormattedMessage().contains("spills to disk")) {
              awaitLatch(replayStarted, 10);
            }
          }
        };
    holdUntilReplay.start();
    Logger logger = (Logger) LogManager.getLogger(SimpleSinkCommand.class);
    logger.addAppender(holdUntilReplay);
    try {
      terminateWhileAddingTheDiskBuffer(sink);
    } finally {
      logger.removeAppender(holdUntilReplay);
    }

    assertEquals(new Backlog(List.of(), true), new Backlog(replayed, spillDirReleased(jobContext)));
  }

  @Test
  @Timeout(30)
  void aFailedTerminateWhileAddingTheDiskBufferKeepsTheSinkUnwrappedForTheRetry(@TempDir Path dir)
      throws Exception {
    JobContext jobContext = jobContext(dir, "20");
    RecordingFlusher flusher = new RecordingFlusher(0);
    flusher.failNextClose = true;
    SpillSink sink = new SpillSink(jobContext, flusher, null, null);

    boolean terminateFailed = terminateWhileAddingTheDiskBuffer(sink);
    boolean diskBufferAdded = storeForward(sink) != SinkStoreForward.noop();
    boolean releasedBeforeRetry = spillDirReleased(jobContext);
    sink.terminate();

    assertEquals(
        new FailedTermination(true, false, true, new Termination(false, 2, false, true)),
        new FailedTermination(
            terminateFailed,
            diskBufferAdded,
            releasedBeforeRetry,
            new Termination(
                false, flusher.closes.get(), sink.isInitialized(), spillDirReleased(jobContext))));
  }

  @Test
  void initializeKeepsTheSinksOwnStoreForward(@TempDir Path dir) throws Exception {
    SinkStoreForward own =
        new ChronicleStoreForward(
            new ChronicleStoreForward.Config(dir.resolve("own"), 1000, 50, 10, "node"),
            t -> false,
            null,
            null,
            null);
    SpillSink sink = new SpillSink(jobContext(dir, "20"), new RecordingFlusher(0), own, null);
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());

    assertSame(own, storeForward(sink));
    sink.terminate();
  }

  @Test
  void noDiskBufferWhenSpillIsOff(@TempDir Path dir) throws Exception {
    SpillSink sink = new SpillSink(jobContext(dir, null), new RecordingFlusher(0), null, null);
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());

    assertSame(SinkStoreForward.noop(), storeForward(sink));
    sink.terminate();
  }

  @Test
  void slowSinkWritesDirectlyWhenSpillIsOff(@TempDir Path dir) throws Exception {
    RecordingFlusher flusher = new RecordingFlusher(50);
    SpillSink sink = new SpillSink(jobContext(dir, null), flusher, null, null);
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());
    ExecutionContext context = sink.getExecutionContext();

    sink.writeToSink(List.of(record(0)), "user", context);
    flusher.laterFlushes.countDown();
    sink.writeToSink(List.of(record(1)), "user", context);

    assertEquals(List.of(record(0), record(1)), flusher.delivered);
    sink.terminate();
  }

  @Test
  void spilledRecordsAreRetriedThreeTimesThenDropped(@TempDir Path dir) throws Exception {
    RecordingFlusher flusher = new RecordingFlusher(50);
    flusher.failLaterFlushes = true;
    SpillSink sink = new SpillSink(jobContext(dir, "20"), flusher, null, null);
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());
    ExecutionContext context = sink.getExecutionContext();

    sink.writeToSink(List.of(record(0)), "user", context);
    sink.writeToSink(List.of(record(1)), "user", context);
    flusher.laterFlushes.countDown();

    await(() -> !storeForward(sink).isBuffering(), 60);
    assertEquals(4, flusher.failedFlushes.get());
    sink.terminate();
  }

  @Test
  void spilledRecordsOfABufferedFlusherStayQueuedThroughADestinationOutage(@TempDir Path dir)
      throws Exception {
    BufferedRecordingFlusher flusher = new BufferedRecordingFlusher(50, 6);
    flusher.enableStoreForward(SinkStoreForward.noop(), t -> t instanceof IOException);
    CountingCounter sinkOutput = new CountingCounter();
    SpillSink sink = new SpillSink(jobContext(dir, "20"), flusher, null, sinkOutput);
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());
    ExecutionContext context = sink.getExecutionContext();

    sink.writeToSink(List.of(record(0)), "user", context);
    sink.writeToSink(List.of(record(1), record(2)), "user", context);

    await(() -> !storeForward(sink).isBuffering());
    assertEquals(
        new Replayed(List.of(record(0), record(1), record(2)), 6, 3),
        new Replayed(flusher.delivered, flusher.failedSends.get(), sinkOutput.total()));
    sink.terminate();
  }

  @Test
  void recordsInTheMemoryBufferAreStoredAheadOfInputThatArrivesWhileBuffering(@TempDir Path dir)
      throws Exception {
    BufferedRecordingFlusher flusher = new BufferedRecordingFlusher(10);
    ChronicleStoreForward store =
        new ChronicleStoreForward(
            new ChronicleStoreForward.Config(dir.resolve("own"), 1_000_000, 50, 10, "node"),
            t -> t instanceof IOException,
            null,
            null,
            null);
    flusher.enableStoreForward(store, t -> t instanceof IOException);
    SpillSink sink = new SpillSink(jobContext(dir, null), flusher, store, null);
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());
    CountDownLatch destinationBack = new CountDownLatch(1);
    CountingCounter counter = new CountingCounter();
    SinkStoreForward.ReplayTarget target =
        flusher.replayTarget((event, ts) -> event, counter, counter, counter, counter);
    store.start(
        records -> {
          destinationBack.await();
          target.deliver(records);
        });
    ExecutionContext context = sink.getExecutionContext();

    sink.writeToSink(List.of(record(1), record(2)), "user", context);
    store.offer(List.of(record(0)));
    sink.writeToSink(List.of(record(3)), "user", context);
    destinationBack.countDown();

    await(() -> !store.isBuffering());
    assertEquals(List.of(record(0), record(1), record(2), record(3)), flusher.delivered);
    sink.terminate();
  }

  @Test
  void spilledRecordsStayQueuedWhileTheSqsDestinationIsDown(@TempDir Path dir) throws Exception {
    ScriptedSqsClient sqs = new ScriptedSqsClient();
    sqs.failures.set(5);
    SpillSink sink = new SpillSink(jobContext(dir, "20"), sqs.flusher(), null, null);
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());
    ExecutionContext context = sink.getExecutionContext();

    sink.writeToSink(List.of(record(0)), "user", context);
    SinkResult spilled = sink.writeToSink(List.of(record(1)), "user", context);

    await(() -> !storeForward(sink).isBuffering());
    assertEquals(
        new SqsReplay(List.of(), List.of(body(0), body(1)), 5, 0),
        new SqsReplay(
            spilled.getFailureEvents(),
            sqs.delivered,
            sqs.sends.get() - 2,
            sink.sinkErrorCounter.total()));
    sink.terminate();
  }

  @Test
  void aSpilledRecordSqsRejectsIsDroppedAfterOneAttempt(@TempDir Path dir) throws Exception {
    ScriptedSqsClient sqs = new ScriptedSqsClient();
    sqs.rejectsLaterSends = true;
    SpillSink sink = new SpillSink(jobContext(dir, "20"), sqs.flusher(), null, null);
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());
    ExecutionContext context = sink.getExecutionContext();

    sink.writeToSink(List.of(record(0)), "user", context);
    SinkResult spilled = sink.writeToSink(List.of(record(1)), "user", context);

    await(() -> !storeForward(sink).isBuffering());
    assertEquals(
        new SqsReplay(List.of(), List.of(body(0)), 0, 1),
        new SqsReplay(
            spilled.getFailureEvents(),
            sqs.delivered,
            sqs.sends.get() - 2,
            sink.sinkErrorCounter.total()));
    sink.terminate();
  }

  @Test
  void spilledRecordsAFlusherRejectsAsAWholeAreRetried(@TempDir Path dir) throws Exception {
    ErrorResultFlusher flusher = new ErrorResultFlusher();
    flusher.wholeRejections.set(2);
    SpillSink sink = new SpillSink(jobContext(dir, "20"), flusher, null, null);
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());
    ExecutionContext context = sink.getExecutionContext();

    sink.writeToSink(List.of(record(0)), "user", context);
    SinkResult spilled = sink.writeToSink(List.of(record(1), record(2)), "user", context);

    await(() -> !storeForward(sink).isBuffering());
    assertEquals(
        new Rejections(List.of(), List.of(record(0), record(1), record(2)), 2, 0),
        new Rejections(
            spilled.getFailureEvents(),
            flusher.delivered,
            flusher.rejectedCalls.get(),
            sink.sinkErrorCounter.total()));
    sink.terminate();
  }

  @Test
  void aRecordAFlusherRejectsAlongsideAcceptedOnesIsDroppedOnReplay(@TempDir Path dir)
      throws Exception {
    ErrorResultFlusher flusher = new ErrorResultFlusher();
    flusher.rejected.add(record(2));
    SpillSink sink = new SpillSink(jobContext(dir, "20"), flusher, null, null);
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());
    ExecutionContext context = sink.getExecutionContext();

    sink.writeToSink(List.of(record(0)), "user", context);
    SinkResult spilled = sink.writeToSink(List.of(record(1), record(2)), "user", context);

    await(() -> !storeForward(sink).isBuffering());
    assertEquals(
        new Rejections(List.of(), List.of(record(0), record(1)), 1, 1),
        new Rejections(
            spilled.getFailureEvents(),
            flusher.delivered,
            flusher.rejectedCalls.get(),
            sink.sinkErrorCounter.total()));
    sink.terminate();
  }

  @Test
  void flushNowOfAPlainFlusherIsItsFlush() throws Exception {
    RecordingFlusher flusher = new RecordingFlusher(0);
    flusher.laterFlushes.countDown();
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    events.add(record(0), record(0));

    assertEquals(flusher.flush(events, Map.of()), flusher.flushNow(events, Map.of()));
    assertEquals(List.of(record(0), record(0)), flusher.delivered);
  }

  @Test
  void spilledRecordThatFailsPreprocessingIsCountedAsAnError(@TempDir Path dir) throws Exception {
    RecordingFlusher flusher = new RecordingFlusher(50);
    SpillSink sink = new SpillSink(jobContext(dir, "20"), flusher, null, null);
    AtomicInteger preprocessCalls = new AtomicInteger();
    sink.preProcessor =
        (event, ts) -> {
          if (preprocessCalls.incrementAndGet() > 2) {
            throw new IllegalArgumentException("bad record");
          }
          return event;
        };
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());
    ExecutionContext context = sink.getExecutionContext();

    sink.writeToSink(List.of(record(0)), "user", context);
    sink.writeToSink(List.of(record(1)), "user", context);
    flusher.laterFlushes.countDown();

    await(() -> sink.errorCounter.total() == 1);
    await(() -> !storeForward(sink).isBuffering());
    assertEquals(List.of(record(0)), flusher.delivered);
    sink.terminate();
  }

  @Test
  void boundedRunDoesNotSpill(@TempDir Path dir) throws Exception {
    SpillSink sink = new SpillSink(jobContext(dir, "20"), new RecordingFlusher(0), null, null);
    sink.setExecutionHooks(
        new ExecutionHooks(() -> {}, mock(ExecutionHooks.Effects.class), Runnable::run));
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());

    assertSame(SinkStoreForward.noop(), storeForward(sink));
    sink.terminate();
  }

  @Test
  void spillAfterMillisParsesThePositiveSetting(@TempDir Path dir) {
    assertEquals(30, SimpleSinkCommand.spillAfterMillis(jobContext(dir, " 30 ")));
  }

  @Test
  void spillAfterMillisIsOffForMissingOrInvalidSettings(@TempDir Path dir) {
    assertEquals(0, SimpleSinkCommand.spillAfterMillis(null));
    assertEquals(
        0, SimpleSinkCommand.spillAfterMillis(JobContext.builder().otherProperties(null).build()));
    assertEquals(0, SimpleSinkCommand.spillAfterMillis(jobContext(dir, "abc")));
    assertEquals(0, SimpleSinkCommand.spillAfterMillis(jobContext(dir, "0")));
    assertEquals(0, SimpleSinkCommand.spillAfterMillis(jobContext(dir, "-5")));
  }

  private static SinkStoreForward storeForward(SpillSink sink) {
    return ((SinkExecutionContext<?>) sink.getExecutionContext()).storeForward();
  }

  private static JobContext jobContext(Path dir, String spillAfterMillis) {
    Map<String, Serializable> properties = new HashMap<>();
    properties.put(JobContext.STORE_FORWARD_DIR, dir.toString());
    if (spillAfterMillis != null) {
      properties.put(JobContext.SINK_SPILL_AFTER_MS, spillAfterMillis);
    }
    return JobContext.builder()
        .otherProperties(properties)
        .metricTags(Map.of(METRIC_TAG_SERVICE, "test", METRIC_TAG_ENV, "test"))
        .build();
  }

  private static RecordFleakData record(int val) {
    return (RecordFleakData) FleakData.wrap(Map.of("val", val));
  }

  private static String body(int val) {
    return toJsonString(record(val));
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    await(condition, 10);
  }

  private static void await(BooleanSupplier condition, int timeoutSeconds)
      throws InterruptedException {
    long deadline = System.nanoTime() + java.time.Duration.ofSeconds(timeoutSeconds).toNanos();
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      Thread.sleep(20);
    }
    fail("condition not met within timeout");
  }

  /**
   * Terminates the sink on another thread while its initialization is adding the disk buffer.
   *
   * @return whether that terminate failed
   */
  private static boolean terminateWhileAddingTheDiskBuffer(SpillSink sink) throws Exception {
    CountDownLatch addingDiskBuffer = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    sink.beforeBatchSize =
        () -> {
          addingDiskBuffer.countDown();
          awaitLatch(release, 20);
        };
    CompletableFuture<Void> initialization =
        CompletableFuture.runAsync(
            () -> sink.initialize(new MetricClientProvider.NoopMetricClientProvider()));
    CompletableFuture<Void> termination;
    try {
      assertTrue(addingDiskBuffer.await(10, TimeUnit.SECONDS));
      termination =
          CompletableFuture.runAsync(
              () -> {
                try {
                  sink.terminate();
                } catch (IOException e) {
                  throw new UncheckedIOException(e);
                }
              });
      termination.handle((result, failure) -> null).get(10, TimeUnit.SECONDS);
    } finally {
      release.countDown();
    }
    initialization.get(10, TimeUnit.SECONDS);
    return termination.isCompletedExceptionally();
  }

  private static Path spillDir(JobContext jobContext) {
    return StoreForwardPaths.resolve(null, jobContext, "node");
  }

  private static ChronicleStoreForward openSpillDir(JobContext jobContext) {
    return new ChronicleStoreForward(
        new ChronicleStoreForward.Config(spillDir(jobContext), 1_000_000, 50, 10, "node"),
        failure -> false,
        null,
        null,
        null);
  }

  private static void leaveBacklog(JobContext jobContext, RecordFleakData record) {
    ChronicleStoreForward store = openSpillDir(jobContext);
    store.offer(List.of(record));
    store.close();
  }

  private static boolean spillDirReleased(JobContext jobContext) {
    try {
      openSpillDir(jobContext).close();
      return true;
    } catch (IllegalStateException alreadyLocked) {
      return false;
    }
  }

  private static void awaitLatch(CountDownLatch latch, int timeoutSeconds) {
    try {
      if (!latch.await(timeoutSeconds, TimeUnit.SECONDS)) {
        throw new IllegalStateException("latch not released within " + timeoutSeconds + " s");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private record Termination(
      boolean terminateFailed, int flusherCloses, boolean initialized, boolean spillDirReleased) {}

  private record FailedTermination(
      boolean terminateFailed,
      boolean diskBufferAdded,
      boolean spillDirReleasedBeforeRetry,
      Termination afterRetry) {}

  private record Backlog(List<RecordFleakData> replayedAfterTerminate, boolean spillDirReleased) {}

  private record Replayed(List<RecordFleakData> delivered, int failedSends, long sinkOutput) {}

  private record SqsReplay(
      List<ErrorOutput> writeFailures, List<String> delivered, int retries, long sinkErrors) {}

  private record Rejections(
      List<ErrorOutput> writeFailures,
      List<RecordFleakData> delivered,
      int rejectedCalls,
      long sinkErrors) {}

  private static final class SpillSink extends SimpleSinkCommand<RecordFleakData> {
    private final Flusher<RecordFleakData> flusher;
    private final SinkStoreForward ownStoreForward;
    private final FleakCounter sinkOutputCounter;
    final CountingCounter errorCounter = new CountingCounter();
    final CountingCounter sinkErrorCounter = new CountingCounter();
    SinkMessagePreProcessor<RecordFleakData> preProcessor = (event, ts) -> event;
    Runnable beforeBatchSize = () -> {};

    SpillSink(
        JobContext jobContext,
        Flusher<RecordFleakData> flusher,
        SinkStoreForward ownStoreForward,
        FleakCounter sinkOutputCounter) {
      super("node", jobContext, null, null);
      this.flusher = flusher;
      this.ownStoreForward = ownStoreForward;
      this.sinkOutputCounter = sinkOutputCounter;
    }

    @Override
    protected int batchSize() {
      beforeBatchSize.run();
      return 100;
    }

    @Override
    public String commandName() {
      return "spill";
    }

    @Override
    protected long spillRetryIntervalMillis() {
      return 50;
    }

    @Override
    protected ExecutionContext createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      FleakCounter noop = new CountingCounter();
      return new SinkExecutionContext<>(
          flusher,
          preProcessor,
          ownStoreForward == null ? SinkStoreForward.noop() : ownStoreForward,
          noop,
          errorCounter,
          sinkOutputCounter == null ? noop : sinkOutputCounter,
          noop,
          sinkErrorCounter);
    }
  }

  private static final class RecordingFlusher
      implements SimpleSinkCommand.Flusher<RecordFleakData> {
    private final long firstFlushDelayMillis;
    final List<RecordFleakData> delivered = new CopyOnWriteArrayList<>();
    final CountDownLatch laterFlushes = new CountDownLatch(1);
    final AtomicInteger failedFlushes = new AtomicInteger();
    final AtomicInteger closes = new AtomicInteger();
    volatile boolean failLaterFlushes = false;
    volatile boolean failNextClose = false;

    RecordingFlusher(long firstFlushDelayMillis) {
      this.firstFlushDelayMillis = firstFlushDelayMillis;
    }

    @Override
    public SimpleSinkCommand.FlushResult flush(
        SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents,
        Map<String, String> metricTags)
        throws InterruptedException {
      if (delivered.isEmpty()) {
        Thread.sleep(firstFlushDelayMillis);
      } else {
        laterFlushes.await();
        if (failLaterFlushes) {
          failedFlushes.incrementAndGet();
          throw new IllegalStateException("remote rejected the write");
        }
      }
      delivered.addAll(preparedInputEvents.preparedList());
      return new SimpleSinkCommand.FlushResult(
          preparedInputEvents.preparedList().size(), 0, new ArrayList<>());
    }

    @Override
    public void close() throws IOException {
      closes.incrementAndGet();
      if (failNextClose) {
        failNextClose = false;
        throw new IOException("close failed");
      }
    }
  }

  private static final class BufferedRecordingFlusher
      extends AbstractBufferedFlusher<RecordFleakData> {
    private final int batchSize;
    private final long firstSendDelayMillis;
    private final AtomicInteger failuresLeft;
    final List<RecordFleakData> delivered = new CopyOnWriteArrayList<>();
    final AtomicInteger failedSends = new AtomicInteger();

    BufferedRecordingFlusher(long firstSendDelayMillis, int failures) {
      this(1, firstSendDelayMillis, failures);
    }

    BufferedRecordingFlusher(int batchSize) {
      this(batchSize, 0, 0);
    }

    private BufferedRecordingFlusher(int batchSize, long firstSendDelayMillis, int failures) {
      super(
          null, null, "node", new CountingCounter(), new CountingCounter(), new CountingCounter());
      this.batchSize = batchSize;
      this.firstSendDelayMillis = firstSendDelayMillis;
      this.failuresLeft = new AtomicInteger(failures);
    }

    @Override
    protected int getBatchSize() {
      return batchSize;
    }

    @Override
    protected SimpleSinkCommand.FlushResult doFlushWithRetry(
        List<Pair<RecordFleakData, RecordFleakData>> batch) throws Exception {
      return doFlush(batch);
    }

    @Override
    protected SimpleSinkCommand.FlushResult doFlush(
        List<Pair<RecordFleakData, RecordFleakData>> batch) throws Exception {
      if (delivered.isEmpty()) {
        Thread.sleep(firstSendDelayMillis);
      } else if (failuresLeft.getAndDecrement() > 0) {
        failedSends.incrementAndGet();
        throw new IOException("destination down");
      }
      batch.forEach(pair -> delivered.add(pair.getRight()));
      return new SimpleSinkCommand.FlushResult(batch.size(), 0, List.of());
    }

    @Override
    protected void ensureCanWriteRecord(RecordFleakData record) {}

    @Override
    public void close() {
      stopFlushTimer();
    }
  }

  /** Accepts the first write slowly so the next one spills; later sends follow the script. */
  private static final class ScriptedSqsClient {
    final SqsClient client = mock(SqsClient.class);
    final List<String> delivered = new CopyOnWriteArrayList<>();
    final AtomicInteger sends = new AtomicInteger();
    final AtomicInteger failures = new AtomicInteger();
    volatile boolean rejectsLaterSends;

    ScriptedSqsClient() {
      when(client.sendMessageBatch(any(SendMessageBatchRequest.class)))
          .thenAnswer(invocation -> send(invocation.getArgument(0)));
    }

    private SendMessageBatchResponse send(SendMessageBatchRequest request)
        throws InterruptedException {
      if (sends.getAndIncrement() == 0) {
        Thread.sleep(50);
      } else if (failures.getAndDecrement() > 0) {
        throw SdkClientException.create("Unable to execute HTTP request: Connection refused");
      } else if (rejectsLaterSends) {
        return SendMessageBatchResponse.builder()
            .failed(
                request.entries().stream()
                    .map(
                        entry ->
                            BatchResultErrorEntry.builder()
                                .id(entry.id())
                                .code("InvalidMessageContents")
                                .message("invalid characters")
                                .senderFault(true)
                                .build())
                    .toList())
            .build();
      }
      request.entries().forEach(entry -> delivered.add(entry.messageBody()));
      return SendMessageBatchResponse.builder()
          .successful(
              request.entries().stream()
                  .map(
                      entry ->
                          SendMessageBatchResultEntry.builder()
                              .id(entry.id())
                              .messageId("m" + entry.id())
                              .build())
                  .toList())
          .build();
    }

    SimpleSinkCommand.Flusher<RecordFleakData> flusher() {
      SqsSinkFlusher sqsFlusher =
          new SqsSinkFlusher(client, AwsCredentialsSource.processIdentity(), "queue");
      return new SimpleSinkCommand.Flusher<>() {
        @Override
        public SimpleSinkCommand.FlushResult flush(
            SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events,
            Map<String, String> metricTags)
            throws Exception {
          return sqsFlusher.flush(asSqsMessages(events), metricTags);
        }

        @Override
        public SimpleSinkCommand.FlushResult flushNow(
            SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events,
            Map<String, String> metricTags)
            throws Exception {
          return sqsFlusher.flushNow(asSqsMessages(events), metricTags);
        }

        @Override
        public void close() {}
      };
    }

    private static SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> asSqsMessages(
        SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events) {
      SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> messages =
          new SimpleSinkCommand.PreparedInputEvents<>();
      events
          .rawAndPreparedList()
          .forEach(
              pair ->
                  messages.add(
                      pair.getLeft(),
                      new SqsOutboundMessage(toJsonString(pair.getRight()), null, null)));
      return messages;
    }
  }

  /** Reports failures as error results, as flushers that do not buffer often do. */
  private static final class ErrorResultFlusher
      implements SimpleSinkCommand.Flusher<RecordFleakData> {
    final List<RecordFleakData> delivered = new CopyOnWriteArrayList<>();
    final List<RecordFleakData> rejected = new CopyOnWriteArrayList<>();
    final AtomicInteger wholeRejections = new AtomicInteger();
    final AtomicInteger rejectedCalls = new AtomicInteger();

    @Override
    public SimpleSinkCommand.FlushResult flush(
        SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events,
        Map<String, String> metricTags)
        throws InterruptedException {
      if (delivered.isEmpty()) {
        Thread.sleep(50);
      } else if (wholeRejections.getAndDecrement() > 0) {
        rejectedCalls.incrementAndGet();
        return new SimpleSinkCommand.FlushResult(
            0,
            0,
            events.preparedList().stream()
                .map(record -> new ErrorOutput(record, "destination unavailable"))
                .toList());
      }
      List<ErrorOutput> errors = new ArrayList<>();
      for (RecordFleakData record : events.preparedList()) {
        if (rejected.contains(record)) {
          errors.add(new ErrorOutput(record, "record rejected"));
        } else {
          delivered.add(record);
        }
      }
      if (!errors.isEmpty()) {
        rejectedCalls.incrementAndGet();
      }
      return new SimpleSinkCommand.FlushResult(
          events.preparedList().size() - errors.size(), 0, errors);
    }

    @Override
    public void close() {}
  }

  private static final class CountingCounter implements FleakCounter {
    private final AtomicLong total = new AtomicLong();

    long total() {
      return total.get();
    }

    @Override
    public void increase(Map<String, String> additionalTags) {
      total.incrementAndGet();
    }

    @Override
    public void increase(long n, Map<String, String> additionalTags) {
      total.addAndGet(n);
    }
  }
}
