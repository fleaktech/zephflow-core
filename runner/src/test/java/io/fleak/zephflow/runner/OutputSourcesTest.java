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

import static io.fleak.zephflow.runner.RunnerTestKit.DEBUG_CONFIG;
import static io.fleak.zephflow.runner.RunnerTestKit.USER;
import static io.fleak.zephflow.runner.RunnerTestKit.edge;
import static io.fleak.zephflow.runner.RunnerTestKit.event;
import static io.fleak.zephflow.runner.RunnerTestKit.node;
import static io.fleak.zephflow.runner.RunnerTestKit.runner;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Where each output record of a node came from, as a test run with step output reports it. */
class OutputSourcesTest {

  /** Drops records whose host is "drop". */
  private static PerRecord filter(String id) {
    return new PerRecord(id, e -> "drop".equals(e.unwrap().get("host")) ? List.of() : List.of(e));
  }

  /** Makes two records of each record. */
  private static PerRecord split(String id) {
    return new PerRecord(
        id,
        e -> List.of(e.copyAndMerge(Map.of("part", FleakData.wrap(1))), e.copyAndMerge(Map.of())));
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
            .run(List.of(event("a"), event("drop"), event("b")), USER, DEBUG_CONFIG);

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
            .run(List.of(event("a"), event("drop")), USER, DEBUG_CONFIG);

    // The merge's input is left's one record and right's four, joined in the order they arrived.
    boolean isLeftFirst =
        result.getOutputByStep().get("merge").keySet().iterator().next().equals("left");
    assertEquals(
        isLeftFirst ? List.of(0, 1, 2) : List.of(0, 1, 4), result.getOutputSources().get("merge"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void placesARecordThatArrivesThroughTwoBranchesOncePerArrival(boolean compiled) {
    // Both filters pass the same record object on, so the merge outputs that object twice.
    DagResult result =
        runner(
                compiled,
                List.of(
                    node("left", filter("left")),
                    node("right", filter("right")),
                    node("merge", filter("merge")),
                    node("after", filter("after"))),
                List.of(edge("left", "merge"), edge("right", "merge"), edge("merge", "after")),
                List.of("left", "right"))
            .run(List.of(event("a")), USER, DEBUG_CONFIG);

    assertEquals(List.of(0, 1), result.getOutputSources().get("after"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void leavesOutANodeThatDoesNotSay(boolean compiled) {
    PerRecord unsaid =
        new PerRecord("unsaid", List::of) {
          @Override
          public ProcessResult process(
              List<RecordFleakData> events, String callingUser, ExecutionContext context) {
            return new ProcessResult(List.copyOf(events), List.of());
          }
        };
    DagResult result =
        runner(
                compiled,
                List.of(node("unsaid", unsaid), node("filter", filter("filter"))),
                List.of(edge("unsaid", "filter")),
                List.of("unsaid"))
            .run(List.of(event("a"), event("drop")), USER, DEBUG_CONFIG);

    assertFalse(result.getOutputSources().containsKey("unsaid"));
    assertEquals(List.of(0), result.getOutputSources().get("filter"));
  }

  /** A command that turns each record into the records {@code process} gives for it. */
  private static class PerRecord extends RunnerTestKit.CountingPassThrough {
    private final Function<RecordFleakData, List<RecordFleakData>> process;

    PerRecord(String nodeId, Function<RecordFleakData, List<RecordFleakData>> process) {
      super(nodeId);
      this.process = process;
    }

    @Override
    protected List<RecordFleakData> processOneEvent(
        RecordFleakData event, String callingUser, ExecutionContext context) {
      return process.apply(event);
    }
  }
}
