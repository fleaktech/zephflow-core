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
import static org.mockito.Mockito.mock;

import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.ScalarCommand;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sample.SampleCommandFactory;
import io.fleak.zephflow.lib.commands.sink.AbstractBufferedFlusher;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.SinkExecutionContext;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A sink write blocked inside one call to a destination that accepted the connection and never
 * answers does not hold termination up past its deadline, whatever the client's own timeout:
 * termination finishes, and the batch fails so the source reads it again.
 */
class TerminateSilentDestinationTest {
  private static final NoSourceDagRunner.DagRunConfig RUN_CONFIG =
      new NoSourceDagRunner.DagRunConfig(true, false);
  private static final Duration DEADLINE = Duration.ofSeconds(1);
  private static final Duration SLACK = Duration.ofSeconds(3);

  private ServerSocket silentDestination;

  @BeforeEach
  void openSilentDestination() throws IOException {
    silentDestination = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
  }

  @AfterEach
  void closeSilentDestination() throws IOException {
    silentDestination.close();
  }

  @Test
  void aWriteBeforeTerminationRunsOnTheThreadThatRunsTheBatch() {
    List<Thread> writers = new ArrayList<>();
    SimpleSinkCommand.Flusher<RecordFleakData> flusher =
        new SimpleSinkCommand.Flusher<>() {
          @Override
          public SimpleSinkCommand.FlushResult flush(
              SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents,
              Map<String, String> metricTags) {
            writers.add(Thread.currentThread());
            return new SimpleSinkCommand.FlushResult(1, 0, List.of());
          }

          @Override
          public void close() {}
        };
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            List.of(Edge.builder().from("source").to("silent").build()),
            new Dag<>(List.of(node("silent", new SilentSink(flusher))), List.of()),
            new MetricClientProvider.NoopMetricClientProvider(),
            mock(DagRunCounters.class),
            false);

    runner.run(List.of(event(), event()), "user", RUN_CONFIG);

    assertEquals(List.of(Thread.currentThread(), Thread.currentThread()), writers);
  }

  record StuckWrite(
      boolean terminateReturnedSoonAfterTheDeadline,
      String batchAfterTermination,
      String batchOnceTheDestinationLetsGo) {}

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aWriteStuckWhenTerminationStartsFailsTheBatchAtTheDeadline(boolean useDlq) throws Exception {
    UnansweredFlusher flusher = new UnansweredFlusher();

    assertEquals(
        new StuckWrite(true, "PipelineTerminatedException", "PipelineTerminatedException"),
        terminateWhileWriting(new SilentSink(flusher), flusher.writing, useDlq));
  }

  /** The write runs on the batch's thread, which only the client itself can free. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aWriteStuckInAClientThatIgnoresInterruptsFailsTheBatchOnceTheClientGivesUp(boolean useDlq)
      throws Exception {
    SilentFlusher flusher = new SilentFlusher(silentDestination);

    assertEquals(
        new StuckWrite(true, "still running", "PipelineTerminatedException"),
        terminateWhileWriting(new SilentSink(flusher), flusher.writing, useDlq));
  }

  record AbandonedBatch(boolean finalFlushStarted, String batch, int laterBranchRecords) {}

  /** The batch left behind comes back while termination still flushes without the lock. */
  @Test
  void aBatchLeftBehindRunsNoLaterBranchWhenItsSinkThrows() throws Exception {
    SilentFlusher flusher = new SilentFlusher(silentDestination);
    SilentSink throwingOnceUnstuck =
        new SilentSink(flusher) {
          @Override
          public SinkResult writeToSink(
              List<RecordFleakData> events, String callingUser, ExecutionContext context) {
            super.writeToSink(events, callingUser, context);
            throw new IllegalStateException("the sink failed after its write");
          }
        };
    CountingSink laterBranch = new CountingSink();
    SlowFinalFlushSink slowFinalFlush = new SlowFinalFlushSink();
    NoSourceDagRunner runner =
        runnerWithASlowFinalFlush(throwingOnceUnstuck, "later", laterBranch, slowFinalFlush);
    ExecutorService batchThread = Executors.newSingleThreadExecutor();
    try {
      Future<?> batch =
          batchThread.submit(() -> runner.run(List.of(event(), event()), "user", RUN_CONFIG));
      assertTrue(flusher.writing.await(10, TimeUnit.SECONDS), "the write never started");
      runner.prepareForTermination(Instant.now().plus(DEADLINE));
      Thread.ofPlatform().daemon().start(runner::terminate);
      boolean flushStarted = slowFinalFlush.started.await(10, TimeUnit.SECONDS);

      silentDestination.close();

      assertEquals(
          new AbandonedBatch(true, "PipelineTerminatedException", 0),
          new AbandonedBatch(
              flushStarted, failureOf(batch, Duration.ofSeconds(10)), laterBranch.records.get()));
    } finally {
      slowFinalFlush.mayEnd.countDown();
      batchThread.shutdownNow();
    }
  }

  record QueuedRun(
      boolean finalFlushStarted,
      String queuedRun,
      int queuedRunRecords,
      boolean terminateReturnedOnceTheFlushEnded) {}

  /** The batch left behind frees the pipeline lock while termination still works without it. */
  @Test
  void aRunQueuedBehindABatchLeftBehindDoesNotRunDuringTheFinalFlush() throws Exception {
    SilentFlusher flusher = new SilentFlusher(silentDestination);
    CountingSink probe = new CountingSink();
    SlowFinalFlushSink slowFinalFlush = new SlowFinalFlushSink();
    NoSourceDagRunner runner =
        runnerWithASlowFinalFlush(new SilentSink(flusher), "probe", probe, slowFinalFlush);
    ExecutorService batchThreads = Executors.newFixedThreadPool(2);
    try {
      batchThreads.submit(() -> runner.run(List.of(event(), event()), "user", RUN_CONFIG));
      assertTrue(flusher.writing.await(10, TimeUnit.SECONDS), "the write never started");
      runner.prepareForTermination(Instant.now().plus(DEADLINE));
      Thread terminator = Thread.ofPlatform().daemon().start(runner::terminate);
      boolean flushStarted = slowFinalFlush.started.await(10, TimeUnit.SECONDS);
      Future<?> queued =
          batchThreads.submit(() -> runner.run(List.of(event()), "user", RUN_CONFIG));

      silentDestination.close();
      String queuedRun = failureOf(queued, Duration.ofSeconds(10));
      int queuedRunRecords = probe.records.get();
      slowFinalFlush.mayEnd.countDown();

      assertEquals(
          new QueuedRun(true, "PipelineTerminatedException", 0, true),
          new QueuedRun(flushStarted, queuedRun, queuedRunRecords, terminator.join(SLACK)));
    } finally {
      slowFinalFlush.mayEnd.countDown();
      batchThreads.shutdownNow();
    }
  }

  /**
   * source → sample → slow, source → silent, source → {@code lastBranch}: the sample holds its
   * record until the final flush, which then stays inside {@code slowFinalFlush}.
   */
  private static NoSourceDagRunner runnerWithASlowFinalFlush(
      SilentSink silent, String lastBranchId, CountingSink lastBranch, SlowFinalFlushSink slow) {
    return new NoSourceDagRunner(
        List.of(
            Edge.builder().from("source").to("sample").build(),
            Edge.builder().from("source").to("silent").build(),
            Edge.builder().from("source").to(lastBranchId).build()),
        new Dag<>(
            List.of(
                node("sample", sample()),
                node("silent", silent),
                node(lastBranchId, lastBranch),
                node("slow", slow)),
            List.of(Edge.builder().from("sample").to("slow").build())),
        new MetricClientProvider.NoopMetricClientProvider(),
        mock(DagRunCounters.class),
        false);
  }

  record FinalFlushIntoTheStuckSink(
      boolean terminateReturnedSoonAfterTheDeadline, int writesTheSinkWasHanded) {}

  /** The final flush's own write to that sink is refused at once: the deadline has passed. */
  @Test
  void theFinalFlushIntoTheSinkABatchIsStuckInDoesNotWaitForIt() throws Exception {
    SilentFlusher flusher = new SilentFlusher(silentDestination);
    AtomicInteger writes = new AtomicInteger();
    SilentSink silent =
        new SilentSink(flusher) {
          @Override
          public SinkResult writeToSink(
              List<RecordFleakData> events, String callingUser, ExecutionContext context) {
            if (!events.isEmpty()) {
              writes.incrementAndGet();
            }
            return super.writeToSink(events, callingUser, context);
          }
        };
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            List.of(
                Edge.builder().from("source").to("sample").build(),
                Edge.builder().from("source").to("silent").build()),
            new Dag<>(
                List.of(node("sample", sample()), node("silent", silent)),
                List.of(Edge.builder().from("sample").to("silent").build())),
            new MetricClientProvider.NoopMetricClientProvider(),
            mock(DagRunCounters.class),
            false);
    ExecutorService batchThread = Executors.newSingleThreadExecutor();
    try {
      batchThread.submit(() -> runner.run(List.of(event(), event()), "user", RUN_CONFIG));
      assertTrue(flusher.writing.await(10, TimeUnit.SECONDS), "the write never started");
      runner.prepareForTermination(Instant.now().plus(DEADLINE));
      Thread terminator = Thread.ofPlatform().daemon().start(runner::terminate);

      // The batch's write of its records, then the final flush's write of the sample
      assertEquals(
          new FinalFlushIntoTheStuckSink(true, 2),
          new FinalFlushIntoTheStuckSink(terminator.join(DEADLINE.plus(SLACK)), writes.get()));
    } finally {
      batchThread.shutdownNow();
    }
  }

  record InterruptedTerminate(boolean returnedSoonAfterTheDeadline, boolean keptItsInterrupt) {}

  @Test
  void anInterruptOfTerminateDoesNotMakeItWaitPastTheDeadline() throws Exception {
    SilentFlusher flusher = new SilentFlusher(silentDestination);
    NoSourceDagRunner runner = runnerWithSampleAnd(new SilentSink(flusher));
    AtomicBoolean keptItsInterrupt = new AtomicBoolean();
    ExecutorService batchThread = Executors.newSingleThreadExecutor();
    try {
      batchThread.submit(() -> runner.run(List.of(event()), "user", RUN_CONFIG));
      assertTrue(flusher.writing.await(10, TimeUnit.SECONDS), "the write never started");
      Thread terminator =
          Thread.ofPlatform()
              .daemon()
              .start(
                  () -> {
                    runner.terminate();
                    keptItsInterrupt.set(Thread.currentThread().isInterrupted());
                  });
      awaitWaiting(terminator);

      terminator.interrupt();
      runner.prepareForTermination(Instant.now().plus(DEADLINE));

      assertEquals(
          new InterruptedTerminate(true, true),
          new InterruptedTerminate(terminator.join(DEADLINE.plus(SLACK)), keptItsInterrupt.get()));
    } finally {
      batchThread.shutdownNow();
    }
  }

  record BatchOutsideAWrite(
      boolean terminateReturnedWhileTheBatchHeldTheLock, boolean terminateReturnedAfterIt) {}

  /** Only a batch inside a sink write is left behind: any other one still works on the state. */
  @Test
  void terminateWaitsPastTheDeadlineForABatchThatIsNotInsideASinkWrite() throws Exception {
    CountDownLatch starting = new CountDownLatch(1);
    CountDownLatch mayStart = new CountDownLatch(1);
    SilentSink slowToStart =
        new SilentSink(new UnansweredFlusher()) {
          @Override
          protected ExecutionContext createExecutionContext(
              MetricClientProvider metricClientProvider,
              JobContext jobContext,
              CommandConfig commandConfig,
              String nodeId) {
            starting.countDown();
            awaitUninterruptibly(mayStart);
            return super.createExecutionContext(
                metricClientProvider, jobContext, commandConfig, nodeId);
          }
        };
    NoSourceDagRunner runner = runnerWithSampleAnd(slowToStart);
    ExecutorService batchThread = Executors.newSingleThreadExecutor();
    try {
      batchThread.submit(() -> runner.run(List.of(event()), "user", RUN_CONFIG));
      assertTrue(starting.await(10, TimeUnit.SECONDS), "the sink never started");
      runner.prepareForTermination(Instant.now().plus(DEADLINE));
      Thread terminator = Thread.ofPlatform().daemon().start(runner::terminate);
      boolean returnedWhileTheBatchHeldTheLock =
          terminator.join(DEADLINE.plus(Duration.ofSeconds(1)));

      mayStart.countDown();

      assertEquals(
          new BatchOutsideAWrite(false, true),
          new BatchOutsideAWrite(
              returnedWhileTheBatchHeldTheLock, terminator.join(Duration.ofSeconds(10))));
    } finally {
      mayStart.countDown();
      batchThread.shutdownNow();
    }
  }

  record StuckTick(String stuckThread, boolean terminateReturnedSoonAfterTheDeadline) {}

  @Test
  void aWindowTickStuckInAWriteDoesNotHoldTerminationUp() throws Exception {
    SilentFlusher flusher = new SilentFlusher(silentDestination);
    AtomicReference<Thread> writer = new AtomicReference<>();
    SilentSink silent =
        new SilentSink(flusher) {
          @Override
          public SinkResult writeToSink(
              List<RecordFleakData> events, String callingUser, ExecutionContext context) {
            if (!events.isEmpty()) {
              writer.set(Thread.currentThread());
            }
            return super.writeToSink(events, callingUser, context);
          }
        };
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            List.of(Edge.builder().from("source").to("window").build()),
            new Dag<>(
                List.of(
                    node("window", new WindowCountCommand("window", 100, Long.MAX_VALUE)),
                    node("silent", silent)),
                List.of(Edge.builder().from("window").to("silent").build())),
            new MetricClientProvider.NoopMetricClientProvider(),
            mock(DagRunCounters.class),
            false);
    try {
      runner.run(List.of(event()), "user", RUN_CONFIG);
      runner.startFlushScheduler("user", 20);
      assertTrue(flusher.writing.await(10, TimeUnit.SECONDS), "the window never flushed");
      runner.prepareForTermination(Instant.now().plus(DEADLINE));
      Thread terminator = Thread.ofPlatform().daemon().start(runner::terminate);

      assertEquals(
          new StuckTick("zephflow-window-flush", true),
          new StuckTick(writer.get().getName(), terminator.join(DEADLINE.plus(SLACK))));
    } finally {
      silentDestination.close();
      assertTrue(writer.get().join(Duration.ofSeconds(10)), "the tick never ended");
    }
  }

  private static NoSourceDagRunner runnerWithSampleAnd(SilentSink silent) {
    return new NoSourceDagRunner(
        List.of(
            Edge.builder().from("source").to("sample").build(),
            Edge.builder().from("source").to("silent").build()),
        new Dag<>(List.of(node("sample", sample()), node("silent", silent)), List.of()),
        new MetricClientProvider.NoopMetricClientProvider(),
        mock(DagRunCounters.class),
        false);
  }

  private static void awaitUninterruptibly(CountDownLatch latch) {
    boolean interrupted = false;
    while (latch.getCount() > 0) {
      try {
        latch.await();
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  @Test
  void aDeadlineBroughtEarlierEndsTheWaitForABatchStuckInAWrite() throws Exception {
    SilentFlusher flusher = new SilentFlusher(silentDestination);
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            List.of(
                Edge.builder().from("source").to("sample").build(),
                Edge.builder().from("source").to("silent").build()),
            new Dag<>(
                List.of(node("sample", sample()), node("silent", new SilentSink(flusher))),
                List.of()),
            new MetricClientProvider.NoopMetricClientProvider(),
            mock(DagRunCounters.class),
            false);
    ExecutorService batchThread = Executors.newSingleThreadExecutor();
    try {
      batchThread.submit(() -> runner.run(List.of(event()), "user", RUN_CONFIG));
      assertTrue(flusher.writing.await(10, TimeUnit.SECONDS), "the write never started");
      Thread terminator = Thread.ofPlatform().daemon().start(runner::terminate);
      awaitWaiting(terminator);

      runner.prepareForTermination(Instant.now().plus(DEADLINE));

      assertTrue(terminator.join(DEADLINE.plus(SLACK)), "terminate kept its first deadline");
    } finally {
      batchThread.shutdownNow();
    }
  }

  @Test
  void aBufferedWriteStuckWhenTerminationStartsFailsTheBatchAtTheDeadline() throws Exception {
    SilentBufferedFlusher flusher = new SilentBufferedFlusher(silentDestination);
    flusher.silent = true;

    assertEquals(
        new StuckWrite(true, "PipelineTerminatedException", "PipelineTerminatedException"),
        terminateWhileWriting(new SilentSink(flusher), flusher.writing, false));
  }

  record StuckFinalFlush(boolean writeStarted, boolean terminateReturnedSoonAfterTheDeadline) {}

  @Test
  void aFinalFlushStuckOnASilentDestinationEndsAtTheDeadline() throws Exception {
    SilentBufferedFlusher flusher = new SilentBufferedFlusher(silentDestination);
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            List.of(Edge.builder().from("source").to("sample").build()),
            new Dag<>(
                List.of(node("sample", sample()), node("silent", new SilentSink(flusher))),
                List.of(Edge.builder().from("sample").to("silent").build())),
            new MetricClientProvider.NoopMetricClientProvider(),
            mock(DagRunCounters.class),
            false);
    runner.run(List.of(event(), event()), "user", RUN_CONFIG);
    flusher.silent = true;

    runner.prepareForTermination(Instant.now().plus(DEADLINE));
    Thread terminator = Thread.ofPlatform().daemon().start(runner::terminate);

    boolean terminateReturned = terminator.join(DEADLINE.plus(SLACK));

    assertEquals(
        new StuckFinalFlush(true, true),
        new StuckFinalFlush(flusher.writing.getCount() == 0, terminateReturned));
  }

  @Test
  void aFinalFlushStuckWhenShutdownIsRequestedEndsAtTheShutdownDeadline() throws Exception {
    SilentBufferedFlusher flusher = new SilentBufferedFlusher(silentDestination);
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            List.of(Edge.builder().from("source").to("sample").build()),
            new Dag<>(
                List.of(node("sample", sample()), node("silent", new SilentSink(flusher))),
                List.of(Edge.builder().from("sample").to("silent").build())),
            new MetricClientProvider.NoopMetricClientProvider(),
            mock(DagRunCounters.class),
            false);
    runner.run(List.of(event(), event()), "user", RUN_CONFIG);
    flusher.silent = true;
    Thread terminator = Thread.ofPlatform().daemon().start(runner::terminate);
    boolean writeStarted = flusher.writing.await(10, TimeUnit.SECONDS);
    awaitWaiting(terminator);

    runner.prepareForTermination(Instant.now().plus(DEADLINE));
    boolean terminateReturned = terminator.join(DEADLINE.plus(SLACK));

    assertEquals(
        new StuckFinalFlush(true, true), new StuckFinalFlush(writeStarted, terminateReturned));
  }

  private StuckWrite terminateWhileWriting(
      SimpleSinkCommand<RecordFleakData> sink, CountDownLatch writing, boolean useDlq)
      throws Exception {
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            List.of(
                Edge.builder().from("source").to("sample").build(),
                Edge.builder().from("source").to("silent").build()),
            new Dag<>(List.of(node("sample", sample()), node("silent", sink)), List.of()),
            new MetricClientProvider.NoopMetricClientProvider(),
            mock(DagRunCounters.class),
            useDlq);
    ExecutorService batchThread = Executors.newSingleThreadExecutor();
    try {
      Future<?> batch = batchThread.submit(() -> runner.run(List.of(event()), "user", RUN_CONFIG));
      assertTrue(writing.await(10, TimeUnit.SECONDS), "the write never started");
      runner.prepareForTermination(Instant.now().plus(DEADLINE));
      Thread terminator = Thread.ofPlatform().daemon().start(runner::terminate);

      boolean terminateReturned = terminator.join(DEADLINE.plus(SLACK));
      String batchAfterTermination = failureOf(batch, Duration.ofSeconds(1));
      silentDestination.close();
      return new StuckWrite(
          terminateReturned, batchAfterTermination, failureOf(batch, Duration.ofSeconds(10)));
    } finally {
      batchThread.shutdownNow();
    }
  }

  /** Waits until the thread blocks on the write's deadline, so a later change must wake it. */
  private static void awaitWaiting(Thread thread) throws InterruptedException {
    Instant giveUp = Instant.now().plusSeconds(10);
    while (thread.getState() != Thread.State.TIMED_WAITING && Instant.now().isBefore(giveUp)) {
      Thread.sleep(10);
    }
  }

  private static String failureOf(Future<?> batch, Duration wait) throws InterruptedException {
    try {
      batch.get(wait.toMillis(), TimeUnit.MILLISECONDS);
      return "none";
    } catch (ExecutionException e) {
      return e.getCause().getClass().getSimpleName();
    } catch (TimeoutException e) {
      return "still running";
    }
  }

  /** Sends a byte and waits for an answer the destination never gives; interrupts do not end it. */
  private static void writeToSilentDestination(ServerSocket destination, CountDownLatch writing)
      throws IOException {
    try (Socket socket = new Socket(destination.getInetAddress(), destination.getLocalPort())) {
      socket.getOutputStream().write(1);
      InputStream answer = socket.getInputStream();
      writing.countDown();
      if (answer.read() < 0) {
        throw new IOException("the destination closed the connection");
      }
    }
  }

  private static RecordFleakData event() {
    return (RecordFleakData) FleakData.wrap(Map.of("host", "a"));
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

  private static Node<OperatorCommand> node(String id, OperatorCommand command) {
    return Node.<OperatorCommand>builder().id(id).nodeContent(command).build();
  }

  /** Waits for an answer that never comes, in a client that ends the wait when interrupted. */
  private static class UnansweredFlusher implements SimpleSinkCommand.Flusher<RecordFleakData> {
    final CountDownLatch writing = new CountDownLatch(1);
    private final CountDownLatch answered = new CountDownLatch(1);

    @Override
    public SimpleSinkCommand.FlushResult flush(
        SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents,
        Map<String, String> metricTags)
        throws InterruptedException {
      writing.countDown();
      answered.await();
      return new SimpleSinkCommand.FlushResult(
          preparedInputEvents.preparedList().size(), 0, List.of());
    }

    @Override
    public void close() {
      // The client does not notice a close while a write is blocked.
    }
  }

  private static class SilentFlusher implements SimpleSinkCommand.Flusher<RecordFleakData> {
    final CountDownLatch writing = new CountDownLatch(1);
    private final ServerSocket destination;

    SilentFlusher(ServerSocket destination) {
      this.destination = destination;
    }

    @Override
    public SimpleSinkCommand.FlushResult flush(
        SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents,
        Map<String, String> metricTags)
        throws IOException {
      writeToSilentDestination(destination, writing);
      return new SimpleSinkCommand.FlushResult(
          preparedInputEvents.preparedList().size(), 0, List.of());
    }

    @Override
    public void close() {
      // The client does not notice a close while a write is blocked.
    }
  }

  private static class SilentBufferedFlusher extends AbstractBufferedFlusher<RecordFleakData> {
    final CountDownLatch writing = new CountDownLatch(1);
    volatile boolean silent;
    private final ServerSocket destination;

    SilentBufferedFlusher(ServerSocket destination) {
      super(
          null,
          null,
          "silent",
          new MetricClientProvider.NoopMetricClientProvider().counter("output", Map.of()),
          new MetricClientProvider.NoopMetricClientProvider().counter("size", Map.of()),
          new MetricClientProvider.NoopMetricClientProvider().counter("errors", Map.of()));
      this.destination = destination;
    }

    @Override
    protected int getBatchSize() {
      return 1;
    }

    @Override
    protected SimpleSinkCommand.FlushResult doFlush(
        List<Pair<RecordFleakData, RecordFleakData>> batch) throws IOException {
      if (silent) {
        writeToSilentDestination(destination, writing);
      }
      return new SimpleSinkCommand.FlushResult(batch.size(), 0, List.of());
    }

    @Override
    protected void ensureCanWriteRecord(RecordFleakData record) {
      // Every record can be written.
    }

    @Override
    public void close() {
      stopFlushTimer();
    }
  }

  /** Holds a write that carries records, as the final flush's does, until the test lets it end. */
  private static class SlowFinalFlushSink extends SilentSink {
    final CountDownLatch started = new CountDownLatch(1);
    final CountDownLatch mayEnd = new CountDownLatch(1);

    SlowFinalFlushSink() {
      super(null);
    }

    @Override
    public SinkResult writeToSink(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      if (events.isEmpty()) {
        return new SinkResult();
      }
      started.countDown();
      try {
        mayEnd.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      return new SinkResult();
    }
  }

  /** Counts the records it is handed, whatever the state of termination. */
  private static class CountingSink extends SilentSink {
    final AtomicInteger records = new AtomicInteger();

    CountingSink() {
      super(null);
    }

    @Override
    public SinkResult writeToSink(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      records.addAndGet(events.size());
      return new SinkResult();
    }
  }

  private static class SilentSink extends SimpleSinkCommand<RecordFleakData> {
    private final Flusher<RecordFleakData> flusher;

    SilentSink(Flusher<RecordFleakData> flusher) {
      super(
          "silent",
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
      return "silentsink";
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
}
