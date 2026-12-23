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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Window output is not a source record, so output a window timer flush cannot deliver is lost: it
 * is counted as errors and logged with the node and the record counts, and the other windows still
 * flush.
 */
class WindowFlushLossTest {

  private static final NoSourceDagRunner.DagRunConfig RUN_CONFIG =
      new NoSourceDagRunner.DagRunConfig(false, false);

  record Outcome(
      List<Long> errorCounts, List<String> errorLogs, List<RecordFleakData> deliveredElsewhere) {}

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void outputAWindowTimerFlushCannotDeliverIsCountedAndLoggedAndOtherWindowsStillFlush(
      boolean compiled) throws InterruptedException {
    List<Long> errorCounts = new CopyOnWriteArrayList<>();
    DagRunCounters counters = mock(DagRunCounters.class);
    doAnswer(
            invocation -> {
              errorCounts.add(invocation.getArgument(0));
              return null;
            })
        .when(counters)
        .increaseErrorEventCounter(anyLong(), any());
    CountDownLatch delivered = new CountDownLatch(1);
    CapturingSinkCommand deliveredSink = new CapturingSinkCommand("delivered", delivered);
    NoSourceDagRunner runner =
        GeneratedCodeProbe.runner(
            compiled,
            List.of(
                Edge.builder().from("source").to("lostWindow").build(),
                Edge.builder().from("source").to("deliveredWindow").build()),
            new Dag<>(
                List.of(
                    node("lostWindow", new WindowCountCommand("lostWindow", 100, Long.MAX_VALUE)),
                    node("failing", new TerminateFlushLossTest.FailingSinkCommand("failing")),
                    node(
                        "deliveredWindow",
                        new WindowCountCommand("deliveredWindow", 100, Long.MAX_VALUE)),
                    node("delivered", deliveredSink)),
                List.of(
                    Edge.builder().from("lostWindow").to("failing").build(),
                    Edge.builder().from("deliveredWindow").to("delivered").build())),
            new MetricClientProvider.NoopMetricClientProvider(),
            counters,
            false);

    List<String> errorLogs;
    try (TerminateFlushLossTest.ErrorLogCapture logs =
        new TerminateFlushLossTest.ErrorLogCapture()) {
      runner.run(List.of(event("a"), event("a"), event("a")), "user", RUN_CONFIG);
      runner.startFlushScheduler("user", 20);
      assertTrue(delivered.await(10, TimeUnit.SECONDS), "the delivered window never flushed");
      awaitLogged(logs.messages);
      errorLogs = logs.messages;
    } finally {
      runner.terminate();
    }

    assertEquals(
        new Outcome(
            List.of(1L),
            List.of(
                "Window flush lost output of node lostWindow (records emitted: 1, failed: 1) at"
                    + " nodes failing (1): database down"),
            List.of(rollup("a", 3))),
        new Outcome(errorCounts, errorLogs, deliveredSink.captured));
  }

  private static void awaitLogged(List<String> messages) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (messages.isEmpty() && System.nanoTime() < deadline) {
      Thread.sleep(10);
    }
  }

  private static RecordFleakData event(String host) {
    return (RecordFleakData) FleakData.wrap(Map.of("host", host));
  }

  private static RecordFleakData rollup(String host, long count) {
    return (RecordFleakData) FleakData.wrap(Map.of("host", host, "count", count));
  }

  private static Node<OperatorCommand> node(String id, OperatorCommand command) {
    return Node.<OperatorCommand>builder().id(id).nodeContent(command).build();
  }
}
