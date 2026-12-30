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
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.PipelineTerminatedException;
import io.fleak.zephflow.api.ScalarSinkCommand;
import io.fleak.zephflow.api.SourceEventAcceptor.RejectedInput;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.NodeExecutionException;
import io.fleak.zephflow.lib.commands.noop.NoopConfigParser;
import io.fleak.zephflow.lib.commands.noop.NoopConfigValidator;
import io.fleak.zephflow.lib.commands.sample.SampleCommand;
import io.fleak.zephflow.lib.commands.sample.SampleCommandFactory;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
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

  @Test
  void withoutASampleARejectionWhileWritingStillFailsTheRun() {
    sink.rejectsWhileWriting = true;
    NoSourceDagRunner runner = runner(false, List.of());

    assertThrows(
        NodeExecutionException.class, () -> runner.run(List.of(event(TOO_LARGE)), USER, CONFIG));
    assertFalse(runner.holdsRecords());
    assertTrue(runner.takeRejectedInputs().isEmpty());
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
    SampleCommand sample =
        (SampleCommand)
            new SampleCommandFactory()
                .createCommand(
                    "sample",
                    JobContext.builder()
                        .metricTags(Map.of(METRIC_TAG_SERVICE, "t", METRIC_TAG_ENV, "t"))
                        .build());
    sample.parseAndValidateArg(Map.of("rules", List.of(Map.of("sampleRate", rate))));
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
    List<Node<OperatorCommand>> nodes = new ArrayList<>();
    List<Edge> edges = new ArrayList<>();
    String previous = SOURCE;
    for (int index = 0; index < samples.size(); index++) {
      String id = "sample-" + index;
      nodes.add(node(id, samples.get(index)));
      edges.add(edge(previous, id));
      previous = id;
    }
    nodes.add(node("sink", sink));
    edges.add(edge(previous, "sink"));
    MetricClientProvider metrics = new MetricClientProvider.NoopMetricClientProvider();
    NoSourceDagRunner runner =
        GeneratedCodeProbe.runner(
            compiled,
            List.of(edges.removeFirst()),
            new Dag<>(nodes, edges),
            metrics,
            DagRunCounters.createPipelineCounters(metrics, Map.of()),
            true);
    runner.deferDeliveryConfirmation();
    return runner;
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
