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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fleak.zephflow.api.CommitBarrierSink;
import io.fleak.zephflow.api.DeliveryNotConfirmedException;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.RecordsNotDeliveredException;
import io.fleak.zephflow.api.SourceEventAcceptor.RejectedInput;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sample.SampleCommandFactory;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

/** What the sinks still hold at the end of the input is sent before they close. */
@Timeout(30)
class LastWritesTest {

  private static final NoSourceDagRunner.DagRunConfig CONFIG =
      new NoSourceDagRunner.DagRunConfig(true, false);

  @Test
  void aRejectionInTheLastPartialBatchIsKnownBeforeTheSinkCloses() throws Exception {
    BufferingTestSink sink = new BufferingTestSink(100, "too-large");
    NoSourceDagRunner runner = runner(sink);
    List<RecordFleakData> input = List.of(event("too-large"));
    runner.run(input, USER, CONFIG);
    runner.run(List.of(event("small")), USER, CONFIG);
    assertEquals(List.of(), runner.takeRejectedInputs());

    runner.finishWrites(USER).get(10, TimeUnit.SECONDS);

    List<RejectedInput> rejected = runner.takeKnownRejectedInputs();
    assertEquals(1, rejected.size());
    assertSame(input, rejected.getFirst().input());
    assertEquals(List.of(List.of("too-large", "small")), sink.sent);
  }

  @Test
  void aSinkWhoseDestinationIsDownDoesNotKeepTheOthersFromFinishing() throws Exception {
    BufferingTestSink down = new BufferingTestSink(100);
    down.destinationAnswers = new CountDownLatch(1);
    BufferingTestSink up = new BufferingTestSink(100, "too-large");
    NoSourceDagRunner runner = runner(down, up);
    runner.run(List.of(event("too-large")), USER, CONFIG);

    Future<?> writes = runner.finishWrites(USER);

    List<RejectedInput> rejected = new ArrayList<>();
    while (rejected.isEmpty()) {
      Thread.sleep(5);
      rejected.addAll(runner.takeKnownRejectedInputs());
    }
    assertFalse(writes.isDone());
    long started = System.nanoTime();
    runner.prepareForTermination(Instant.now().plusSeconds(1));
    runner.terminate();
    Duration took = Duration.ofNanos(System.nanoTime() - started);
    assertTrue(took.compareTo(Duration.ofSeconds(5)) < 0, took::toString);
  }

  @Test
  void terminateLetsASlowLastWriteEndBeforeItClosesTheSink() throws Exception {
    BufferingTestSink slow = new BufferingTestSink(100);
    slow.destinationAnswers = new CountDownLatch(1);
    NoSourceDagRunner runner = runner(slow);
    runner.run(List.of(event("a")), USER, CONFIG);
    runner.finishWrites(USER);
    assertTrue(slow.sending.await(10, TimeUnit.SECONDS));

    Thread terminate = Thread.ofPlatform().start(runner::terminate);
    assertFalse(terminate.join(Duration.ofMillis(300)));
    slow.destinationAnswers.countDown();
    terminate.join();

    assertEquals(List.of(List.of("a")), slow.sent);
    assertFalse(slow.closedWhileSending.get());
  }

  @Test
  void rejectionsTakenWhileTheSinksCloseAreNotLost() {
    NoSourceDagRunner[] closing = new NoSourceDagRunner[1];
    BufferingTestSink sink =
        new BufferingTestSink(2, "too-large") {
          @Override
          public List<RejectedWrite> takeRejectedWrites() {
            List<RejectedWrite> taken = super.takeRejectedWrites();
            closing[0].terminate();
            return taken;
          }
        };
    NoSourceDagRunner runner = closing[0] = runner(sink);
    runner.run(List.of(event("too-large")), USER, CONFIG);
    runner.run(List.of(event("small")), USER, CONFIG);

    assertThrows(DeliveryNotConfirmedException.class, runner::takeRejectedInputs);

    assertEquals(1, runner.takeKnownRejectedInputs().size());
    assertThrows(DeliveryNotConfirmedException.class, runner::takeRejectedInputs);
  }

  enum End {
    NORMAL,
    SIGTERM
  }

  /** The dead sink is closed first, so the other one cannot count on its own close. */
  @ParameterizedTest
  @CsvSource({"sample,NORMAL", "sample,SIGTERM", "window,NORMAL", "window,SIGTERM"})
  void whatANodeHoldsReachesAHealthySinkWhileAnotherNeverAnswers(String holder, End end)
      throws Exception {
    BufferingTestSink dead = new BufferingTestSink(100);
    dead.destinationAnswers = new CountDownLatch(1);
    BufferingTestSink healthy = new BufferingTestSink(100);
    NoSourceDagRunner runner =
        runner(
            List.of(node("dead", dead), node("holder", holder(holder)), node("healthy", healthy)),
            List.of(edge(SOURCE, "dead"), edge(SOURCE, "holder")),
            List.of(edge("holder", "healthy")));
    runner.run(List.of(event("held")), USER, CONFIG);
    if (end == End.SIGTERM) {
      runner.prepareForTermination(Instant.now().plusSeconds(2));
    }
    runner.finishWrites(USER);
    assertTrue(dead.sending.await(10, TimeUnit.SECONDS));

    Thread terminate = Thread.ofPlatform().daemon().start(runner::terminate);

    awaitSent(healthy);
    assertEquals(List.of(List.of("held")), healthy.sent);
    runner.prepareForTermination(Instant.now().plusSeconds(1));
    assertTrue(terminate.join(Duration.ofSeconds(5)));
  }

  /** Its close delivers what is under way, for as long as it did before. */
  @Test
  void terminateLeavesTheLastWritesOfASinkThatDeliversThemInItsCloseToThatClose() throws Exception {
    UnacknowledgedSink dead = new UnacknowledgedSink();
    NoSourceDagRunner runner =
        runner(List.of(node("dead", dead)), List.of(edge(SOURCE, "dead")), List.of());
    runner.run(List.of(event("a")), USER, CONFIG);
    runner.finishWrites(USER);
    assertTrue(dead.waiting.await(10, TimeUnit.SECONDS));

    Thread terminate = Thread.ofPlatform().daemon().start(runner::terminate);

    assertTrue(terminate.join(Duration.ofSeconds(5)), "terminate waits for the acknowledgement");
  }

  @Test
  void recordsOfEverySinkThatDidNotDeliverAreCounted() {
    BufferingTestSink down = new BufferingTestSink(100);
    down.destinationDown = true;
    BufferingTestSink up = new BufferingTestSink(100, "too-large");
    BufferingTestSink alsoDown = new BufferingTestSink(100);
    alsoDown.destinationDown = true;
    NoSourceDagRunner runner = runner(down, up, alsoDown);
    runner.run(List.of(event("a"), event("b")), USER, CONFIG);

    runner.terminate();

    String message =
        assertThrows(RecordsNotDeliveredException.class, runner::checkLastWrites).getMessage();
    assertTrue(
        message.endsWith(
            "sink sink-0 (bufferingtestsink) did not confirm the delivery of 2 records,"
                + " sink sink-2 (bufferingtestsink) did not confirm the delivery of 2 records"),
        message);
  }

  @Test
  void aRejectionNobodyTookCountsAsNotDelivered() throws Exception {
    BufferingTestSink sink = new BufferingTestSink(100, "too-large");
    NoSourceDagRunner runner = runner(sink);
    runner.run(List.of(event("too-large"), event("small")), USER, CONFIG);
    runner.finishWrites(USER).get(10, TimeUnit.SECONDS);
    runner.terminate();

    String message =
        assertThrows(RecordsNotDeliveredException.class, runner::checkLastWrites).getMessage();

    assertTrue(message.endsWith("did not confirm the delivery of 1 record"), message);
  }

  /** The sink writes on the releasing thread, so only the run knows that the record failed. */
  @ParameterizedTest
  @CsvSource({"true", "false"})
  void aHeldRecordWhoseWriteOutlastsTheRunCountsAsNotDelivered(boolean failsAtTheEnd)
      throws Exception {
    StuckSink stuck = new StuckSink();
    NoSourceDagRunner runner =
        runner(
            List.of(node("window", holder("window")), node("stuck", stuck)),
            List.of(edge(SOURCE, "window")),
            List.of(edge("window", "stuck")));
    runner.run(List.of(event("held")), USER, CONFIG);
    runner.finishWrites(USER);
    assertTrue(stuck.writing.await(10, TimeUnit.SECONDS));
    runner.prepareForTermination(Instant.now().plusSeconds(1));
    if (failsAtTheEnd) {
      stuck.gaveUp.countDown();
    }

    runner.terminate();

    String message =
        assertThrows(RecordsNotDeliveredException.class, runner::checkLastWrites).getMessage();
    assertTrue(
        message.endsWith("sink stuck (capturingsink) did not confirm the delivery of 1 record"),
        message);
  }

  /** The destination answers only once the run is ending, and it is up. */
  @ParameterizedTest
  @CsvSource({"true", "false"})
  void aLateRejectionForItsContentIsNotCountedAsUndelivered(boolean useDlq) throws Exception {
    BufferingTestSink slow = new BufferingTestSink(100, "too-large");
    slow.destinationAnswers = new CountDownLatch(1);
    NoSourceDagRunner runner =
        runner(List.of(node("slow", slow)), List.of(edge(SOURCE, "slow")), List.of(), useDlq);
    List<RecordFleakData> input = List.of(event("small"), event("too-large"));
    runner.run(input, USER, CONFIG);
    runner.finishWrites(USER);
    assertTrue(slow.sending.await(10, TimeUnit.SECONDS));
    runner.prepareForTermination(Instant.now().plusSeconds(10));
    slow.destinationAnswers.countDown();

    runner.terminate();

    if (useDlq) {
      List<RejectedInput> rejected = runner.takeLastRejectedInputs();
      assertEquals(1, rejected.size());
      assertSame(input, rejected.getFirst().input());
    }
    runner.checkLastWrites();
    assertEquals(List.of(List.of("small", "too-large")), slow.sent);
  }

  enum FailsBy {
    THROWING,
    REPORTING
  }

  /** The window's record is no input's, so no dead-letter queue takes it. */
  @ParameterizedTest
  @CsvSource({"THROWING,true", "THROWING,false", "REPORTING,true", "REPORTING,false"})
  void aHeldRecordThatFailsAtOnceCountsWhetherOrNotTerminationHasStarted(
      FailsBy failsBy, boolean releasedBeforeTermination) throws Exception {
    NoSourceDagRunner runner = windowBefore(new FailingSink(failsBy));
    runner.run(List.of(event("held")), USER, CONFIG);
    if (releasedBeforeTermination) {
      runner.finishWrites(USER).get(10, TimeUnit.SECONDS);
    }

    runner.terminate();

    String message =
        assertThrows(RecordsNotDeliveredException.class, runner::checkLastWrites).getMessage();
    assertTrue(
        message.endsWith("sink sink (capturingsink) did not confirm the delivery of 1 record"),
        message);
  }

  @ParameterizedTest
  @CsvSource({"true", "false"})
  void aHeldRecordRejectedForItsContentDoesNotCount(boolean releasedBeforeTermination)
      throws Exception {
    NoSourceDagRunner runner = windowBefore(new BufferingTestSink(1, "held"));
    runner.run(List.of(event("held")), USER, CONFIG);
    if (releasedBeforeTermination) {
      runner.finishWrites(USER).get(10, TimeUnit.SECONDS);
    }

    runner.terminate();

    runner.checkLastWrites();
  }

  @Test
  void aSampledRecordRejectedInTheFinalFlushIsReportedWithItsInput() {
    NoSourceDagRunner runner =
        runner(
            List.of(
                node("sample", holder("sample")), node("sink", new BufferingTestSink(1, "held"))),
            List.of(edge(SOURCE, "sample")),
            List.of(edge("sample", "sink")));
    List<RecordFleakData> input = List.of(event("held"));
    runner.run(input, USER, CONFIG);

    runner.terminate();

    List<RejectedInput> rejected = runner.takeLastRejectedInputs();
    assertEquals(1, rejected.size());
    assertSame(input, rejected.getFirst().input());
    runner.checkLastWrites();
  }

  @ParameterizedTest
  @EnumSource(FailsBy.class)
  void aSampledRecordTheDestinationDidNotTakeInTheFinalFlushCounts(FailsBy failsBy) {
    NoSourceDagRunner runner =
        runner(
            List.of(node("sample", holder("sample")), node("sink", new FailingSink(failsBy))),
            List.of(edge(SOURCE, "sample")),
            List.of(edge("sample", "sink")));
    runner.run(List.of(event("held")), USER, CONFIG);

    runner.terminate();

    assertEquals(List.of(), runner.takeLastRejectedInputs());
    assertThrows(RecordsNotDeliveredException.class, runner::checkLastWrites);
  }

  @Test
  void aRecordAWindowReleasedBeforeTheEndDoesNotCountWhenItFailsAtOnce() throws Exception {
    FailingSink sink = new FailingSink(FailsBy.REPORTING);
    NoSourceDagRunner runner =
        runner(
            List.of(
                node("window", new WindowCountCommand("window", 20, Long.MAX_VALUE)),
                node("sink", sink)),
            List.of(edge(SOURCE, "window")),
            List.of(edge("window", "sink")));
    runner.run(List.of(event("held")), USER, CONFIG);

    runner.startFlushScheduler(USER, 20);
    assertTrue(sink.failed.await(10, TimeUnit.SECONDS));
    // Waits for the lock, so for the end of that flush
    runner.run(List.of(), USER, CONFIG);
    runner.terminate();

    runner.checkLastWrites();
  }

  private static NoSourceDagRunner windowBefore(OperatorCommand sink) {
    return runner(
        List.of(node("window", holder("window")), node("sink", sink)),
        List.of(edge(SOURCE, "window")),
        List.of(edge("window", "sink")));
  }

  /** Its destination is down, and it says so while the record is written. */
  private static final class FailingSink extends CapturingSinkCommand {
    final CountDownLatch failed = new CountDownLatch(1);
    private final FailsBy failsBy;

    FailingSink(FailsBy failsBy) {
      super("sink", null);
      this.failsBy = failsBy;
    }

    @Override
    public SinkResult writeToSink(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      if (events.isEmpty()) {
        return new SinkResult(0, 0, List.of());
      }
      failed.countDown();
      if (failsBy == FailsBy.THROWING) {
        throw new IllegalStateException("down");
      }
      return new SinkResult(
          events.size(), 0, events.stream().map(e -> ErrorOutput.undelivered(e, "down")).toList());
    }
  }

  /** Answers nothing, and fails once it gives up. */
  private static final class StuckSink extends CapturingSinkCommand {
    final CountDownLatch writing = new CountDownLatch(1);
    final CountDownLatch gaveUp = new CountDownLatch(1);

    StuckSink() {
      super("stuck", null);
    }

    @Override
    public SinkResult writeToSink(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      if (events.isEmpty()) {
        return new SinkResult(0, 0, List.of());
      }
      writing.countDown();
      try {
        gaveUp.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      return new SinkResult(
          events.size(),
          0,
          events.stream().map(e -> ErrorOutput.undelivered(e, "refused")).toList());
    }
  }

  private static void awaitSent(BufferingTestSink sink) throws InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    while (sink.sent.isEmpty() && System.nanoTime() < deadline) {
      Thread.sleep(5);
    }
  }

  private static OperatorCommand holder(String kind) {
    if (kind.equals("window")) {
      return new WindowCountCommand("holder", Long.MAX_VALUE, Long.MAX_VALUE);
    }
    OperatorCommand sample =
        new SampleCommandFactory()
            .createCommand(
                "holder",
                JobContext.builder().metricTags(Map.of("service", "s", "env", "test")).build());
    sample.parseAndValidateArg(Map.of("rules", List.of(Map.of("sampleRate", 10))));
    return sample;
  }

  /** Accepts records at once, as a Kafka producer does, and is never told they arrived. */
  private static final class UnacknowledgedSink extends CapturingSinkCommand
      implements CommitBarrierSink {
    final CountDownLatch waiting = new CountDownLatch(1);

    UnacknowledgedSink() {
      super("dead", null);
    }

    @Override
    public void deferDeliveryConfirmation() {}

    @Override
    public void awaitDeliveryConfirmation() throws InterruptedException {
      waiting.countDown();
      new CountDownLatch(1).await();
    }
  }

  private static NoSourceDagRunner runner(BufferingTestSink... sinks) {
    List<Node<OperatorCommand>> nodes = new ArrayList<>();
    List<Edge> edges = new ArrayList<>();
    for (int index = 0; index < sinks.length; index++) {
      nodes.add(node("sink-" + index, sinks[index]));
      edges.add(edge(SOURCE, "sink-" + index));
    }
    return runner(nodes, edges, List.of());
  }

  private static NoSourceDagRunner runner(
      List<Node<OperatorCommand>> nodes, List<Edge> sourceEdges, List<Edge> edges) {
    return runner(nodes, sourceEdges, edges, true);
  }

  private static NoSourceDagRunner runner(
      List<Node<OperatorCommand>> nodes, List<Edge> sourceEdges, List<Edge> edges, boolean useDlq) {
    MetricClientProvider metrics = new MetricClientProvider.NoopMetricClientProvider();
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            sourceEdges,
            new Dag<>(nodes, edges),
            metrics,
            DagRunCounters.createPipelineCounters(metrics, Map.of()),
            useDlq);
    runner.deferDeliveryConfirmation();
    return runner;
  }
}
