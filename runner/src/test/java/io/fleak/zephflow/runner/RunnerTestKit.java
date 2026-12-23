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
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/** Records, nodes and runners for runner tests that build small DAGs by hand. */
final class RunnerTestKit {

  static final String SOURCE = "source";
  static final String USER = "u";
  static final NoSourceDagRunner.DagRunConfig DEBUG_CONFIG =
      new NoSourceDagRunner.DagRunConfig(true, true);

  private RunnerTestKit() {}

  static RecordFleakData event(String host) {
    return (RecordFleakData) FleakData.wrap(Map.of("host", host));
  }

  static Node<OperatorCommand> node(String id, OperatorCommand cmd) {
    return Node.<OperatorCommand>builder().id(id).nodeContent(cmd).build();
  }

  static Edge edge(String from, String to) {
    return Edge.builder().from(from).to(to).build();
  }

  /** A runner whose source feeds {@code entryNodeIds}, with routing compiled or not. */
  static NoSourceDagRunner runner(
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

  static class CountingPassThrough extends ScalarCommand {
    final AtomicInteger processCalls = new AtomicInteger();

    CountingPassThrough(String nodeId) {
      super(nodeId, null, new NoopConfigParser(), new NoopConfigValidator());
    }

    @Override
    public String commandName() {
      return "countingpassthrough";
    }

    @Override
    public ProcessResult process(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      processCalls.incrementAndGet();
      return super.process(events, callingUser, context);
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
      return List.of(event);
    }
  }
}
