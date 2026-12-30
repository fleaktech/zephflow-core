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

import io.fleak.zephflow.api.DeliveryNotConfirmedException;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.SourceEventAcceptor.RejectedInput;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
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

  private static NoSourceDagRunner runner(BufferingTestSink... sinks) {
    List<Node<OperatorCommand>> nodes = new ArrayList<>();
    List<Edge> edges = new ArrayList<>();
    for (int index = 0; index < sinks.length; index++) {
      nodes.add(node("sink-" + index, sinks[index]));
      edges.add(edge(SOURCE, "sink-" + index));
    }
    MetricClientProvider metrics = new MetricClientProvider.NoopMetricClientProvider();
    NoSourceDagRunner runner =
        new NoSourceDagRunner(
            edges,
            new Dag<>(nodes, List.of()),
            metrics,
            DagRunCounters.createPipelineCounters(metrics, Map.of()),
            true);
    runner.deferDeliveryConfirmation();
    return runner;
  }
}
