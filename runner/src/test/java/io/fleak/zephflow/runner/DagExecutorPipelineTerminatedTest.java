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

import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.api.CommandFactory;
import io.fleak.zephflow.api.CommandType;
import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.SourceCommand;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.noop.NoopConfigParser;
import io.fleak.zephflow.lib.commands.noop.NoopConfigValidator;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition.DagNode;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DagExecutorPipelineTerminatedTest {

  @TempDir Path dir;

  @Test
  void aBatchAfterTheRunnerTerminatedReachesTheSourceAsPipelineTerminated() throws Exception {
    AtomicReference<String> lateBatchFailure = new AtomicReference<>();
    Map<String, CommandFactory> factories =
        Map.of(
            "src",
            SigtermFlushTest.factory(
                CommandType.SOURCE, id -> new LateBatchSource(id, lateBatchFailure)),
            "sink",
            SigtermFlushTest.factory(
                CommandType.SINK,
                id -> new SigtermFlushTest.FileSink(id, dir.resolve("sink.jsonl"))));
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
            .jobId("terminated_job")
            .environment("test_env")
            .service("test_service")
            .build();

    DagExecutor.createDagExecutor(
            jobConfig, factories, new MetricClientProvider.NoopMetricClientProvider())
        .executeDag();

    assertEquals("PipelineTerminatedException", lateBatchFailure.get());
  }

  /** Terminates the pipeline, as a shutdown hook does, then hands over one more batch. */
  static class LateBatchSource extends SourceCommand {
    private final AtomicReference<String> lateBatchFailure;

    LateBatchSource(String nodeId, AtomicReference<String> lateBatchFailure) {
      super(
          nodeId, JobContext.builder().build(), new NoopConfigParser(), new NoopConfigValidator());
      this.lateBatchFailure = lateBatchFailure;
    }

    @Override
    public void execute(String callingUser, SourceEventAcceptor sourceEventAcceptor)
        throws Exception {
      sourceEventAcceptor.terminate();
      try {
        sourceEventAcceptor.accept(List.of((RecordFleakData) FleakData.wrap(Map.of("id", "late"))));
      } catch (RuntimeException e) {
        lateBatchFailure.set(e.getClass().getSimpleName());
      }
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
    protected ExecutionContext createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      return () -> {};
    }
  }
}
