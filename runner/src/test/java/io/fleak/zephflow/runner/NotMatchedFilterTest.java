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
import static org.junit.jupiter.api.Assertions.*;

import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.OperatorCommandRegistry;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition.DagNode;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class NotMatchedFilterTest {
  private static final String USER = "user";
  private static final NoSourceDagRunner.DagRunConfig RUN_CONFIG =
      new NoSourceDagRunner.DagRunConfig(false, false);
  private static final JobContext JOB_CONTEXT =
      JobContext.builder().metricTags(Map.of(METRIC_TAG_SERVICE, "t", METRIC_TAG_ENV, "t")).build();
  private static final Map<String, Object> NOT_MATCHED = Map.of("notMatched", true);

  private static final DagRunnerService SERVICE =
      new DagRunnerService(
          new DagCompiler(OperatorCommandRegistry.OPERATOR_COMMANDS),
          new MetricClientProvider.NoopMetricClientProvider());

  private static DagNode node(
      String id, String commandName, Map<String, Object> config, String... outputs) {
    return DagNode.builder()
        .id(id)
        .commandName(commandName)
        .config(config)
        .outputs(new ArrayList<>(Arrays.asList(outputs)))
        .build();
  }

  private static DagNode route(String... outputs) {
    return node("route", "noop", Map.of(), outputs);
  }

  private static DagNode filter(String id, String expression) {
    return node(id, "filter", Map.of("expression", expression));
  }

  private static RecordFleakData event(Object value) {
    return (RecordFleakData) FleakData.wrap(Map.of("a", value));
  }

  private static List<RecordFleakData> run(List<DagNode> dag, List<RecordFleakData> events) {
    NoSourceDagRunner runner = SERVICE.createForTestRun(dag, JOB_CONTEXT);
    try {
      DagResult result = runner.run(events, USER, RUN_CONFIG);
      return result.outputEvents.getOrDefault("rest", List.of());
    } finally {
      runner.terminate();
    }
  }

  @Test
  void notMatchedFilterReceivesOnlyTheEventsNoSiblingFilterKept() {
    List<DagNode> dag =
        List.of(
            route("one", "upToTwo", "rest"),
            filter("one", "$.a == 1"),
            filter("upToTwo", "$.a <= 2"),
            node("rest", "filter", NOT_MATCHED));

    List<RecordFleakData> rest = run(dag, List.of(event(1), event(2), event(3), event(4)));

    assertEquals(List.of(event(3), event(4)), rest);
  }

  @Test
  void namesWhereEachRecordTheNotMatchedFilterKeptCameFrom() {
    List<DagNode> dag =
        List.of(
            route("one", "rest"), filter("one", "$.a == 1"), node("rest", "filter", NOT_MATCHED));
    NoSourceDagRunner runner = SERVICE.createForTestRun(dag, JOB_CONTEXT);
    try {
      DagResult result =
          runner.run(
              List.of(event(1), event(2), event(1), event(3)),
              USER,
              new NoSourceDagRunner.DagRunConfig(true, true));

      assertEquals(List.of(1, 3), result.getOutputSources().get("rest"));
    } finally {
      runner.terminate();
    }
  }

  @Test
  void nonFilterSiblingsDoNotCountAsMatching() {
    List<DagNode> dag =
        List.of(
            route("one", "copy", "rest"),
            filter("one", "$.a == 1"),
            node("copy", "eval", Map.of("expression", "$")),
            node("rest", "filter", NOT_MATCHED));

    List<RecordFleakData> rest = run(dag, List.of(event(1), event(2)));

    assertEquals(List.of(event(2)), rest);
  }

  @Test
  void anEventASiblingFilterFailsOnIsWithheldFromNotMatched() {
    List<DagNode> dag =
        List.of(
            route("parsed", "rest"),
            filter("parsed", "parse_int($.a) == 1"),
            node("rest", "filter", NOT_MATCHED));

    List<RecordFleakData> rest = run(dag, List.of(event("1"), event("2"), event("not a number")));

    assertEquals(List.of(event("2")), rest);
  }

  @Test
  void dagsWithoutANotMatchedFilterStillSendEveryEventToEveryChild() {
    List<DagNode> dag =
        List.of(route("one", "rest"), filter("one", "$.a == 1"), filter("rest", "$.a >= 1"));

    List<RecordFleakData> rest = run(dag, List.of(event(1), event(2)));

    assertEquals(List.of(event(1), event(2)), rest);
  }

  @Test
  void rejectsANotMatchedFilterWithoutASiblingFilter() {
    List<DagNode> dag =
        List.of(
            route("copy", "rest"),
            node("copy", "eval", Map.of("expression", "$")),
            node("rest", "filter", NOT_MATCHED));

    DagCompilationException failure =
        assertThrows(DagCompilationException.class, () -> compile(dag));

    assertEquals("rest", failure.getNodeId());
    assertEquals(DagCompilationException.ErrorType.VALIDATION_FAILED, failure.getErrorType());
  }

  @Test
  void rejectsTwoNotMatchedFiltersUnderOneParent() {
    List<DagNode> dag =
        List.of(
            route("one", "rest", "restAgain"),
            filter("one", "$.a == 1"),
            node("rest", "filter", NOT_MATCHED),
            node("restAgain", "filter", NOT_MATCHED));

    DagCompilationException failure =
        assertThrows(DagCompilationException.class, () -> compile(dag));

    assertEquals(DagCompilationException.ErrorType.VALIDATION_FAILED, failure.getErrorType());
  }

  @Test
  void rejectsANotMatchedFilterWithTwoParents() {
    List<DagNode> dag =
        List.of(
            route("left", "right"),
            node("left", "noop", Map.of(), "one", "rest"),
            node("right", "noop", Map.of(), "rest"),
            filter("one", "$.a == 1"),
            node("rest", "filter", NOT_MATCHED));

    DagCompilationException failure =
        assertThrows(DagCompilationException.class, () -> compile(dag));

    assertEquals("rest", failure.getNodeId());
    assertEquals(DagCompilationException.ErrorType.VALIDATION_FAILED, failure.getErrorType());
  }

  @Test
  void entryNodesAreSiblingsUnderTheRunInput() {
    List<DagNode> dag = List.of(filter("one", "$.a == 1"), node("rest", "filter", NOT_MATCHED));

    List<RecordFleakData> rest = run(dag, List.of(event(1), event(2)));

    assertEquals(List.of(event(2)), rest);
  }

  @Test
  void rejectsANotMatchedFilterAloneAtTheEntryOfTheDag() {
    List<DagNode> dag = List.of(node("rest", "filter", NOT_MATCHED));

    DagCompilationException failure =
        assertThrows(DagCompilationException.class, () -> compile(dag));

    assertEquals("rest", failure.getNodeId());
    assertEquals(DagCompilationException.ErrorType.VALIDATION_FAILED, failure.getErrorType());
  }

  @Test
  void rejectsANotMatchedFilterThatAlsoHasAnExpression() {
    List<DagNode> dag =
        List.of(
            route("one", "rest"),
            filter("one", "$.a == 1"),
            node("rest", "filter", Map.of("notMatched", true, "expression", "$.a == 2")));

    DagCompilationException failure =
        assertThrows(DagCompilationException.class, () -> compile(dag));

    assertEquals("rest", failure.getNodeId());
    assertEquals(DagCompilationException.ErrorType.NODE_COMPILATION, failure.getErrorType());
  }

  private static void compile(List<DagNode> dag) {
    SERVICE.createForTestRun(dag, JOB_CONTEXT);
  }
}
