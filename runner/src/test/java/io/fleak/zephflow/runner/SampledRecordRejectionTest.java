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

import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.api.CommitBarrierSink;
import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.DeliveryNotConfirmedException;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.PipelineTerminatedException;
import io.fleak.zephflow.api.ScalarSinkCommand;
import io.fleak.zephflow.api.SourceEventAcceptor.RejectedInput;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.ArrayFleakData;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.NodeExecutionException;
import io.fleak.zephflow.lib.commands.eval.EvalCommandFactory;
import io.fleak.zephflow.lib.commands.noop.NoopConfigParser;
import io.fleak.zephflow.lib.commands.noop.NoopConfigValidator;
import io.fleak.zephflow.lib.commands.sample.SampleCommand;
import io.fleak.zephflow.lib.commands.sample.SampleCommandFactory;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import java.lang.ref.WeakReference;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** A rejected record that a Sample node released is traced to the input it was held from. */
class SampledRecordRejectionTest {

  private static final String TOO_LARGE = "too-large";
  private static final NoSourceDagRunner.DagRunConfig CONFIG =
      new NoSourceDagRunner.DagRunConfig(true, false);

  private final RejectingSink sink = new RejectingSink();

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void theHeldRecordIsRejectedAndNotTheOneThatCompletedItsGroup(
      boolean compiled, boolean whileWriting) {
    sink.rejectsWhileWriting = whileWriting;
    NoSourceDagRunner runner = runner(compiled, List.of(keepsFirst(2)));
    List<RecordFleakData> first = List.of(event(TOO_LARGE));

    runner.run(first, USER, CONFIG);
    runner.run(List.of(event("completes")), USER, CONFIG);

    assertRejected(first, first.getFirst(), runner.takeRejectedInputs());
    assertTrue(runner.takeRejectedInputs().isEmpty());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theOthersOfTheReleasingInputAreStillWrittenTogether(boolean compiled) {
    NoSourceDagRunner runner = runner(compiled, List.of(keepsFirst(2)));

    runner.run(List.of(event("held")), USER, CONFIG);
    runner.run(List.of(event("a"), event("b"), event("c"), event("d"), event("e")), USER, CONFIG);

    assertEquals(List.of(List.of("held"), List.of("b", "d")), sink.writes);
  }

  @Test
  void onlyTheKeptRecordOfTheSameInputIsNamed() {
    NoSourceDagRunner runner = runner(false, List.of(keepsFirst(2)));
    List<RecordFleakData> input = List.of(event("a"), event("b"), event(TOO_LARGE), event("d"));

    runner.run(input, USER, CONFIG);

    assertRejected(input, input.get(2), runner.takeRejectedInputs());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRecordHeldByTwoSamplesIsTracedThroughBoth(boolean whileWriting) {
    sink.rejectsWhileWriting = whileWriting;
    NoSourceDagRunner runner = runner(false, List.of(keepsFirst(2), keepsFirst(2)));
    List<RecordFleakData> first = List.of(event(TOO_LARGE));

    runner.run(first, USER, CONFIG);
    for (int i = 0; i < 3; i++) {
      runner.run(List.of(event("other")), USER, CONFIG);
    }

    assertRejected(first, first.getFirst(), runner.takeRejectedInputs());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRecordReleasedAtTheEndOfTheInputIsTraced(boolean whileWriting) throws Exception {
    sink.rejectsWhileWriting = whileWriting;
    NoSourceDagRunner runner = runner(false, List.of(keepsFirst(10)));
    List<RecordFleakData> first = List.of(event(TOO_LARGE));
    runner.run(first, USER, CONFIG);

    runner.finishWrites(USER).get(10, TimeUnit.SECONDS);

    assertRejected(first, first.getFirst(), runner.takeRejectedInputs());
    runner.finishWrites(USER).get(10, TimeUnit.SECONDS);
    runner.terminate();
    assertEquals(1, sink.writes.size());
  }

  @Test
  void aHeldRecordThatFailsDuringTerminationIsReadAgainAsBefore() {
    sink.rejectsWhileWriting = true;
    NoSourceDagRunner runner = runner(false, List.of(keepsFirst(2)));
    runner.run(List.of(event(TOO_LARGE)), USER, CONFIG);
    runner.prepareForTermination(Instant.now().plusSeconds(60));

    assertThrows(
        PipelineTerminatedException.class,
        () -> runner.run(List.of(event("completes")), USER, CONFIG));
  }

  /** A failure then may come from the termination, so it is no reason to dead-letter the record. */
  @Test
  void aReleasedRecordThatFailsAtOnceDuringTerminationIsNotReported() {
    NoSourceDagRunner runner =
        fileSourceRunner(true, List.of(keepsFirst(2)), new BufferingTestSink(1, TOO_LARGE));
    runner.run(List.of(event(TOO_LARGE)), USER, CONFIG);
    runner.prepareForTermination(Instant.now().plusSeconds(60));

    assertThrows(
        PipelineTerminatedException.class,
        () -> runner.run(List.of(event("completes")), USER, CONFIG));

    assertTrue(runner.takeKnownRejectedInputs().isEmpty());
  }

  @Test
  void anInputIsHandledOnceItsHeldRecordIsReleased() throws Exception {
    NoSourceDagRunner runner = runner(false, List.of(keepsFirst(2)));
    List<RecordFleakData> input = List.of(event("held"));
    runner.run(input, USER, CONFIG);
    DeliveryCheck handled = runner.markHandled(List.of(input));

    assertTrue(runner.markDelivery().isDelivered());
    assertFalse(handled.isDelivered());
    assertThrows(DeliveryNotConfirmedException.class, handled::awaitDelivered);
    List<RecordFleakData> next = List.of(event("completes"), event("held next"));
    runner.run(next, USER, CONFIG);
    assertTrue(handled.isDelivered());
    assertFalse(runner.markHandled(List.of(next)).isDelivered());
  }

  @Test
  void anInputWithoutAHeldRecordDoesNotWaitForAnotherInputs() {
    NoSourceDagRunner runner = runner(false, List.of(keepsFirst(3)));
    List<RecordFleakData> first = List.of(event("held"));
    List<RecordFleakData> second = List.of(event("dropped"));
    runner.run(first, USER, CONFIG);
    runner.run(second, USER, CONFIG);

    assertTrue(runner.markHandled(List.of(second)).isDelivered());
    assertFalse(runner.markHandled(List.of(first, second)).isDelivered());
  }

  @Test
  void anInputWhoseRecordIsHeldWhenTheTerminationStartsIsNeverHandled() {
    NoSourceDagRunner runner = runner(false, List.of(keepsFirst(2)));
    List<RecordFleakData> input = List.of(event("held"));
    runner.run(input, USER, CONFIG);
    DeliveryCheck handled = runner.markHandled(List.of(input));

    runner.prepareForTermination(Instant.now().plusSeconds(60));
    runner.run(List.of(event("completes")), USER, CONFIG);

    assertFalse(handled.isDelivered());
  }

  @Test
  void withoutASampleARejectionWhileWritingStillFailsTheRun() {
    sink.rejectsWhileWriting = true;
    NoSourceDagRunner runner = runner(false, List.of());

    assertThrows(
        NodeExecutionException.class, () -> runner.run(List.of(event(TOO_LARGE)), USER, CONFIG));
    assertFalse(runner.holdsRecords());
    assertTrue(runner.takeRejectedInputs().isEmpty());
  }

  /** The released record completes the sink's batch, which holds an earlier one of its input. */
  @Test
  void anEarlierRecordOfTheInputRejectedWithTheReleasedOneIsNotLost() throws Exception {
    BufferingTestSink buffering = new BufferingTestSink(2, TOO_LARGE);
    NoSourceDagRunner runner = runner(false, List.of(sample(2, "held")), buffering);
    List<RecordFleakData> first = List.of(event(TOO_LARGE), event("held"));

    runner.run(first, USER, CONFIG);
    runner.run(List.of(event("held")), USER, CONFIG);

    assertEquals(List.of(List.of(TOO_LARGE, "held")), buffering.sent);
    assertRejected(first, first.getFirst(), runner.takeRejectedInputs());
  }

  @ParameterizedTest
  @ValueSource(strings = {TOO_LARGE, "other"})
  void eitherOfTwoRecordsReleasedFromOneInputIsTraced(String rejected) throws Exception {
    BufferingTestSink buffering = new BufferingTestSink(2, rejected);
    NoSourceDagRunner runner = runner(false, List.of(sample(2, TOO_LARGE, "other")), buffering);
    List<RecordFleakData> first = List.of(event(TOO_LARGE), event("other"));

    runner.run(first, USER, CONFIG);
    runner.run(List.of(event(TOO_LARGE), event("other")), USER, CONFIG);

    assertEquals(List.of(List.of(TOO_LARGE, "other")), buffering.sent);
    assertRejected(
        first,
        rejected.equals(TOO_LARGE) ? first.getFirst() : first.getLast(),
        runner.takeRejectedInputs());
  }

  @Test
  void aSinkThatBlocksOnAReleasedRecordHoldsUpNeitherTheCallerNorTermination() throws Exception {
    BufferingTestSink blocked = new BufferingTestSink(1);
    blocked.destinationAnswers = new CountDownLatch(1);
    NoSourceDagRunner runner = runner(false, List.of(keepsFirst(10)), blocked);
    runner.run(List.of(event("held")), USER, CONFIG);

    Future<?> writes = runner.finishWrites(USER);

    assertTrue(blocked.sending.await(10, TimeUnit.SECONDS));
    assertFalse(writes.isDone());
    runner.prepareForTermination(Instant.now().plusSeconds(1));
    Thread terminate = Thread.ofPlatform().daemon().start(runner::terminate);
    assertTrue(terminate.join(Duration.ofSeconds(5)), "termination waits for the blocked write");
  }

  @ParameterizedTest
  @ValueSource(strings = {"$.event", "$.events", "dict(host='a', kept=$)"})
  void recordsMadeByANodeKeepNoneOfTheSourcesInMemory(String expression) {
    NoSourceDagRunner runner =
        fileSourceRunner(
            true, List.of(sample(2, "none"), eval(expression)), new BufferingTestSink(50));
    List<WeakReference<RecordFleakData>> read = new ArrayList<>();
    for (int i = 0; i < 300; i++) {
      List<RecordFleakData> input = new ArrayList<>();
      for (int j = 0; j < 10; j++) {
        Map<String, FleakData> payload =
            Map.of(
                "event", event("a"), "events", new ArrayFleakData(List.of(event("a"), event("b"))));
        input.add(new RecordFleakData(payload));
        read.add(new WeakReference<>(input.getLast()));
      }
      runner.run(input, USER, CONFIG);
    }

    long inMemory = BufferingTestSink.inMemory(read, 100);

    assertTrue(inMemory <= 100, () -> inMemory + " records in memory");
  }

  @Test
  void aCheckDoesNotKeepAReleasedInputInMemory() {
    NoSourceDagRunner runner =
        fileSourceRunner(true, List.of(keepsFirst(2)), new BufferingTestSink(1));
    List<WeakReference<RecordFleakData>> held = new ArrayList<>();
    List<DeliveryCheck> checks = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      checks.add(holdAndRelease(runner, held));
    }
    long inMemory;
    int attempts = 0;
    do {
      inMemory = BufferingTestSink.inMemoryAfterOneCollection(held);
      // The nodes' maps let go of collected records when they are used again
      for (int i = 0; i < 100; i++) {
        holdAndRelease(runner, new ArrayList<>());
      }
    } while (inMemory > 0 && ++attempts < 50);

    assertEquals(0, inMemory);
    assertTrue(checks.stream().allMatch(DeliveryCheck::isDelivered));
  }

  private static DeliveryCheck holdAndRelease(
      NoSourceDagRunner runner, List<WeakReference<RecordFleakData>> held) {
    List<RecordFleakData> input = List.of(event("held"));
    held.add(new WeakReference<>(input.getFirst()));
    runner.run(input, USER, CONFIG);
    DeliveryCheck check = runner.markHandled(List.of(input));
    assertFalse(check.isDelivered());
    runner.run(List.of(event("completes")), USER, CONFIG);
    return check;
  }

  @ParameterizedTest
  @CsvSource({"true,true,1", "false,true,0", "true,false,0"})
  void aFileSourceHearsOfRejectionsWithADlqAndANodeThatHoldsRecords(
      boolean useDlq, boolean samples, int reported) throws Exception {
    NoSourceDagRunner runner =
        fileSourceRunner(
            useDlq,
            samples ? List.of(keepsFirst(1)) : List.of(),
            new BufferingTestSink(100, TOO_LARGE));

    runner.run(List.of(event(TOO_LARGE)), USER, CONFIG);
    runner.finishWrites(USER).get(10, TimeUnit.SECONDS);

    assertEquals(reported, runner.takeRejectedInputs().size());
    assertEquals(useDlq && samples, runner.holdsRecords());
  }

  private static void assertRejected(
      List<RecordFleakData> input, RecordFleakData written, List<RejectedInput> rejected) {
    assertEquals(1, rejected.size(), rejected::toString);
    assertSame(input, rejected.getFirst().input());
    assertSame(written, rejected.getFirst().written());
    assertEquals("sink", rejected.getFirst().nodeId());
    assertEquals("too large", rejected.getFirst().errorMessage());
  }

  /** Keeps the first record of every group. */
  private static SampleCommand keepsFirst(int rate) {
    return sample(List.of(Map.of("sampleRate", rate)));
  }

  /** Samples each of the hosts on its own and passes the others through. */
  private static SampleCommand sample(int rate, String... hosts) {
    return sample(
        Stream.of(hosts)
            .map(host -> Map.of("condition", "$.host == '" + host + "'", "sampleRate", rate))
            .toList());
  }

  private static SampleCommand sample(List<?> rules) {
    SampleCommand sample =
        (SampleCommand)
            new SampleCommandFactory()
                .createCommand(
                    "sample",
                    JobContext.builder()
                        .metricTags(Map.of(METRIC_TAG_SERVICE, "t", METRIC_TAG_ENV, "t"))
                        .build());
    sample.parseAndValidateArg(Map.of("rules", rules));
    sample.setRandom(
        new Random() {
          @Override
          public int nextInt(int bound) {
            return bound - 1;
          }
        });
    return sample;
  }

  /** The source, the samples in a row, and the sink. */
  private NoSourceDagRunner runner(boolean compiled, List<SampleCommand> samples) {
    return runner(compiled, samples, sink);
  }

  private static NoSourceDagRunner runner(
      boolean compiled, List<SampleCommand> samples, OperatorCommand sink) {
    NoSourceDagRunner runner = runner(compiled, true, samples, sink);
    runner.deferDeliveryConfirmation();
    return runner;
  }

  private static NoSourceDagRunner fileSourceRunner(
      boolean useDlq, List<? extends OperatorCommand> commands, OperatorCommand sink) {
    NoSourceDagRunner runner = runner(false, useDlq, commands, sink);
    runner.reportRejectionsOfHeldRecords();
    return runner;
  }

  private static OperatorCommand eval(String expression) {
    OperatorCommand eval =
        new EvalCommandFactory()
            .createCommand(
                "eval",
                JobContext.builder()
                    .metricTags(Map.of(METRIC_TAG_SERVICE, "t", METRIC_TAG_ENV, "t"))
                    .build());
    eval.parseAndValidateArg(Map.of("expression", expression));
    return eval;
  }

  private static NoSourceDagRunner runner(
      boolean compiled,
      boolean useDlq,
      List<? extends OperatorCommand> commands,
      OperatorCommand sink) {
    List<Node<OperatorCommand>> nodes = new ArrayList<>();
    List<Edge> edges = new ArrayList<>();
    String previous = SOURCE;
    for (int index = 0; index < commands.size(); index++) {
      String id = "node-" + index;
      nodes.add(node(id, commands.get(index)));
      edges.add(edge(previous, id));
      previous = id;
    }
    nodes.add(node("sink", sink));
    edges.add(edge(previous, "sink"));
    MetricClientProvider metrics = new MetricClientProvider.NoopMetricClientProvider();
    return GeneratedCodeProbe.runner(
        compiled,
        List.of(edges.removeFirst()),
        new Dag<>(nodes, edges),
        metrics,
        DagRunCounters.createPipelineCounters(metrics, Map.of()),
        useDlq);
  }

  /** Rejects the too large records, while it writes them or later. */
  private static final class RejectingSink extends ScalarSinkCommand implements CommitBarrierSink {
    final List<List<String>> writes = new ArrayList<>();
    boolean rejectsWhileWriting;
    private final List<RejectedWrite> rejected = new ArrayList<>();
    private List<RecordFleakData> input;

    RejectingSink() {
      super("sink", null, new NoopConfigParser(), new NoopConfigValidator());
    }

    @Override
    public SinkResult writeToSink(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      if (!events.isEmpty()) {
        writes.add(events.stream().map(RejectingSink::host).toList());
      }
      List<ErrorOutput> errors = new ArrayList<>();
      for (RecordFleakData event : events) {
        if (!host(event).equals(TOO_LARGE)) {
          continue;
        }
        if (rejectsWhileWriting) {
          errors.add(new ErrorOutput(event, "too large"));
        } else {
          rejected.add(new RejectedWrite(input, event, "too large"));
        }
      }
      return new SinkResult(events.size(), events.size() - errors.size(), errors);
    }

    private static String host(RecordFleakData event) {
      return (String) event.unwrap().get("host");
    }

    @Override
    public void attributeWritesTo(List<RecordFleakData> input) {
      this.input = input;
    }

    @Override
    public List<RejectedWrite> takeRejectedWrites() {
      List<RejectedWrite> taken = List.copyOf(rejected);
      rejected.clear();
      return taken;
    }

    @Override
    public void deferDeliveryConfirmation() {}

    @Override
    public void awaitDeliveryConfirmation() {}

    @Override
    public String commandName() {
      return "rejectingsink";
    }

    @Override
    protected ExecutionContext createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      return () -> {};
    }
  }
}
