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

import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.ScalarSinkCommand;
import io.fleak.zephflow.api.execution.ExecutionHooks;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;

/** Writes records through a sink command around a given flusher, as a pipeline run does. */
public final class SinkCommandHarness {
  private SinkCommandHarness() {}

  /**
   * @param hooks the bounded execution's hooks, or null for an ordinary write
   */
  public static <T> ScalarSinkCommand.SinkResult write(
      SimpleSinkCommand.Flusher<T> flusher,
      SimpleSinkCommand.SinkMessagePreProcessor<T> preprocessor,
      List<RecordFleakData> records,
      ExecutionHooks hooks) {
    SimpleSinkCommand<T> command =
        new SimpleSinkCommand<>(
            "sink",
            JobContext.builder().build(),
            config -> new CommandConfig() {},
            (config, node, job) -> {}) {
          @Override
          protected int batchSize() {
            return 10;
          }

          @Override
          public String commandName() {
            return "test-sink";
          }

          @Override
          protected ExecutionContext createExecutionContext(
              MetricClientProvider metrics, JobContext job, CommandConfig config, String node) {
            FleakCounter counter =
                new MetricClientProvider.NoopMetricClientProvider.NoopFleakCounter();
            return new SinkExecutionContext<>(
                flusher, preprocessor, counter, counter, counter, counter, counter);
          }
        };
    if (hooks != null) {
      command.setExecutionHooks(hooks);
    }
    command.initialize(new MetricClientProvider.NoopMetricClientProvider());
    try {
      return command.writeToSink(records, "user", command.getExecutionContext());
    } finally {
      abort(command);
    }
  }

  private static void abort(SimpleSinkCommand<?> command) {
    try {
      command.abort();
    } catch (IOException failure) {
      throw new UncheckedIOException(failure);
    }
  }
}
