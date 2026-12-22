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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.ScalarCommand;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.noop.NoopConfigParser;
import io.fleak.zephflow.lib.commands.noop.NoopConfigValidator;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Where each output record of a node came from, as a test run with step output reports it. */
class OutputSourcesTest {

  private static final String SOURCE = "source";
  private static final String USER = "u";
  private static final NoSourceDagRunner.DagRunConfig DEBUG_CONFIG =
      new NoSourceDagRunner.DagRunConfig(true, true);

  private static RecordFleakData event(String host) {
    return (RecordFleakData) FleakData.wrap(Map.of("host", host));
  }

  private static List<RecordFleakData> events(String... hosts) {
    return Arrays.stream(hosts).map(OutputSourcesTest::event).toList();
  }

  private static Node<OperatorCommand> node(String id, OperatorCommand command) {
    return Node.<OperatorCommand>builder().id(id).nodeContent(command).build();
  }

  private static Edge edge(String from, String to) {
    return Edge.builder().from(from).to(to).build();
  }

  private static NoSourceDagRunner runner(
      boolean compiled,
      List<Node<OperatorCommand>> nodes,
      List<Edge> edges,
      List<String> entryNodeIds) {
    return GeneratedCodeProbe.runner(
        compiled,
        entryNodeIds.stream().map(id -> edge(SOURCE, id)).toList(),
        new Dag<>(nodes, edges),
        new MetricClientProvider.NoopMetricClientProvider(),
        DagRunCounters.createPipelineCounters(
            new MetricClientProvider.NoopMetricClientProvider(), Map.of()),
        false);
  }

  /** Drops records whose host is "drop" and keeps the rest. */
  private static ScalarCommand filter(String id) {
    return new PerRecord(
        id, event -> "drop".equals(event.unwrap().get("host")) ? List.of() : List.of(event));
  }

  /** Makes two records of each record. */
  private static ScalarCommand split(String id) {
    return new PerRecord(
        id,
        event ->
            List.of(
                event.copyAndMerge(Map.of("part", FleakData.wrap(1))),
                event.copyAndMerge(Map.of("part", FleakData.wrap(2)))));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void namesTheInputEachRecordCameFrom(boolean compiled) {
    DagResult result =
        runner(
                compiled,
                List.of(node("filter", filter("filter")), node("split", split("split"))),
                List.of(edge("filter", "split")),
                List.of("filter"))
            .run(events("a", "drop", "b"), USER, DEBUG_CONFIG);

    assertEquals(List.of(0, 2), result.getOutputSources().get("filter"));
    assertEquals(List.of(0, 0, 1, 1), result.getOutputSources().get("split"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void countsAnEarlierUpstreamsRecordsFirst(boolean compiled) {
    DagResult result =
        runner(
                compiled,
                List.of(
                    node("left", filter("left")),
                    node("right", split("right")),
                    node("merge", filter("merge"))),
                List.of(edge("left", "merge"), edge("right", "merge")),
                List.of("left", "right"))
            .run(events("a", "drop"), USER, DEBUG_CONFIG);

    // The merge's input is left's one record and right's four, joined in the order they arrived.
    boolean isLeftFirst =
        List.copyOf(result.getOutputByStep().get("merge").keySet()).getFirst().equals("left");
    assertEquals(
        isLeftFirst ? List.of(0, 1, 2) : List.of(0, 1, 4), result.getOutputSources().get("merge"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void leavesOutANodeThatDoesNotSay(boolean compiled) {
    DagResult result =
        runner(
                compiled,
                List.of(node("grouped", new Unsaid("grouped")), node("filter", filter("filter"))),
                List.of(edge("grouped", "filter")),
                List.of("grouped"))
            .run(events("a", "drop"), USER, DEBUG_CONFIG);

    assertFalse(result.getOutputSources().containsKey("grouped"));
    assertEquals(List.of(0), result.getOutputSources().get("filter"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void reportsNoSourcesWithoutStepOutput(boolean compiled) {
    DagResult result =
        runner(compiled, List.of(node("filter", filter("filter"))), List.of(), List.of("filter"))
            .run(events("a"), USER, new NoSourceDagRunner.DagRunConfig(false, false));

    assertTrue(result.getOutputSources().isEmpty());
  }

  /** A command that turns each record into the records {@code process} gives for it. */
  private static class PerRecord extends ScalarCommand {
    private final Function<RecordFleakData, List<RecordFleakData>> process;

    PerRecord(String nodeId, Function<RecordFleakData, List<RecordFleakData>> process) {
      super(nodeId, null, new NoopConfigParser(), new NoopConfigValidator());
      this.process = process;
    }

    @Override
    public String commandName() {
      return "perrecord";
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
    protected List<RecordFleakData> processOneEvent(
        RecordFleakData event, String callingUser, ExecutionContext context) {
      return process.apply(event);
    }
  }

  /** Overrides {@code process} and passes every record on without saying where each came from. */
  private static class Unsaid extends PerRecord {
    Unsaid(String nodeId) {
      super(nodeId, List::of);
    }

    @Override
    public ProcessResult process(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      return new ProcessResult(List.copyOf(events), List.of());
    }
  }
}
