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
package io.fleak.zephflow.lib.commands.assertion;

import static io.fleak.zephflow.lib.utils.MiscUtils.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.ScalarCommand;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.BooleanPrimitiveFleakData;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.antlr.EvalExpressionParser;
import io.fleak.zephflow.lib.commands.eval.compiled.CompiledExpression;
import io.fleak.zephflow.lib.commands.eval.compiled.ExpressionCompiler;
import io.fleak.zephflow.lib.utils.AntlrUtils;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Created by bolei on 11/13/24 */
class AssertionCommandTest {

  private FleakCounter inputMessageCounter;
  private FleakCounter outputMessageCounter;
  private FleakCounter errorCounter;
  private MetricClientProvider metricClientProvider;

  @BeforeEach
  public void setup() {
    metricClientProvider = mock();
    inputMessageCounter = mock();
    outputMessageCounter = mock();
    errorCounter = mock();
    when(metricClientProvider.counter(eq(METRIC_NAME_INPUT_EVENT_COUNT), any()))
        .thenReturn(inputMessageCounter);
    when(metricClientProvider.counter(eq(METRIC_NAME_OUTPUT_EVENT_COUNT), any()))
        .thenReturn(outputMessageCounter);
    when(metricClientProvider.counter(eq(METRIC_NAME_ERROR_EVENT_COUNT), any()))
        .thenReturn(errorCounter);
  }

  @Test
  void process_BooleanExpression() {
    AssertionCommandFactory assertionCommandFactory = new AssertionCommandFactory(true);
    AssertionCommand assertionCommand =
        (AssertionCommand) assertionCommandFactory.createCommand("my_node", TestUtils.JOB_CONTEXT);
    assertionCommand.parseAndValidateArg(Map.of("expression", "$.foo %2 == 0 "));

    RecordFleakData r0 = (RecordFleakData) FleakData.wrap(Map.of("foo", 0));
    RecordFleakData r1 = (RecordFleakData) FleakData.wrap(Map.of("foo", 1));

    assert r0 != null;
    assert r1 != null;
    assertionCommand.initialize(metricClientProvider);
    var context = assertionCommand.getExecutionContext();
    ScalarCommand.ProcessResult processResult =
        assertionCommand.process(List.of(r0, r1), "test_user", context);

    assertEquals(List.of(r0), processResult.getOutput());
    assertEquals(
        List.of(new ErrorOutput(r1, "assertion '$.foo %2 == 0' failed")),
        processResult.getFailureEvents());

    verify(inputMessageCounter, times(2)).increase(any());
    verify(outputMessageCounter).increase(any());
    verify(errorCounter).increase(any());
  }

  @Test
  void andFailureNamesTheFalseClause() {
    assertEquals(
        "assertion '$.actor != null and $.account != null' failed: '$.account != null' is false",
        failAssertion("$.actor != null and $.account != null"));
  }

  @Test
  void andFailureNamesTheFirstFalseClause() {
    assertEquals(
        "assertion '$.account != null and $.missing != null' failed: '$.account != null' is false",
        failAssertion("$.account != null and $.missing != null"));
  }

  @Test
  void andFailureCountsNullClauseAsFalse() {
    assertEquals(
        "assertion '$.actor != null and $.account' failed: '$.account' is false",
        failAssertion("$.actor != null and $.account"));
  }

  @Test
  void orFailureSaysNoClauseIsTrue() {
    assertEquals(
        "assertion '$.a == 1 or $.b == 2' failed: no clause is true",
        failAssertion("$.a == 1 or $.b == 2"));
  }

  @Test
  void parenthesisedGroupIsReportedWhole() {
    assertEquals(
        "assertion '($.a == 1 or $.b == 2) and $.account != null' failed:"
            + " '($.a == 1 or $.b == 2)' is false",
        failAssertion("($.a == 1 or $.b == 2) and $.account != null"));
  }

  @Test
  void andClauseThatThrowsIsReportedWithItsReason() {
    String message = failAssertion("$.actor != null and parse_int($.actor) > 0");
    assertTrue(
        message.startsWith(
            "assertion '$.actor != null and parse_int($.actor) > 0' failed:"
                + " 'parse_int($.actor) > 0' raised: "),
        message);
    assertTrue(message.contains("alice"), message);
  }

  @Test
  void orClauseThatThrowsIsReportedWithItsReason() {
    String message = failAssertion("parse_int($.actor) > 0 or $.b == 2");
    assertTrue(
        message.startsWith(
            "assertion 'parse_int($.actor) > 0 or $.b == 2' failed:"
                + " 'parse_int($.actor) > 0' raised: "),
        message);
  }

  @Test
  void singleClauseThatThrowsFailsWithoutReason() {
    assertEquals(
        "assertion 'parse_int($.actor) > 0' failed", failAssertion("parse_int($.actor) > 0"));
  }

  @Test
  void clauseThatThrowsWithoutMessageIsReportedByExceptionType() {
    assertEquals(
        "assertion '$.actor and $.a == 1 or $.b == 2' failed:"
            + " '$.actor and $.a == 1' raised: UnsupportedOperationException",
        failAssertion("$.actor and $.a == 1 or $.b == 2"));
  }

  @Test
  void orFailureCountsNullClausesAsFalse() {
    assertEquals(
        "assertion '$.account or $.missing' failed: no clause is true",
        failAssertion("$.account or $.missing"));
  }

  @Test
  void nonBooleanClauseFailsTheAssertion() {
    assertEquals(
        "assertion '$.actor != null and dict(a=1)' failed: 'dict(a=1)' is not a boolean",
        failAssertion("$.actor != null and dict(a=1)"));
    assertEquals(
        "assertion 'dict(a=1) or true' failed: 'dict(a=1)' is not a boolean",
        failAssertion("dict(a=1) or true"));
  }

  @Test
  void onlyTheTopLevelIsSplit() {
    assertEquals(
        "assertion '$.a == 1 and $.b == 2 or $.c == 3' failed: no clause is true",
        failAssertion("$.a == 1 and $.b == 2 or $.c == 3"));
    assertEquals(
        "assertion '$.c == 3 or $.actor != null and $.account != null' failed: no clause is true",
        failAssertion("$.c == 3 or $.actor != null and $.account != null"));
  }

  @Test
  void clauseTextKeepsLineBreaks() {
    assertEquals(
        "assertion '$.actor != null\n  and $.account\n    != null' failed:"
            + " '$.account\n    != null' is false",
        failAssertion("\n$.actor != null\n  and $.account\n    != null\n"));
  }

  @Test
  void compoundAssertionPassesWhenItHolds() {
    assertTrue(passesAssertion("$.actor != null and $.actor == 'alice'"));
    assertTrue(passesAssertion("$.account or $.actor == 'alice'"));
    // the clause after a true one is not evaluated, so its exception does not fail the record
    assertTrue(passesAssertion("$.actor == 'alice' or parse_int($.actor) > 0"));
    assertTrue(passesAssertion("$.a == 1 and $.b == 2 or $.actor == 'alice'"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "$.actor != null and $.account != null",
        "$.actor != null and $.actor == 'alice'",
        "$.a == 1 or $.b == 2",
        "$.a == 1 or $.actor == 'alice'",
        "$.account or $.actor == 'alice'",
        "$.actor != null and $.account",
        "$.actor != null and parse_int($.actor) > 0",
        "$.account != null and parse_int($.actor) > 0",
        "$.account != null and dict(a=1)",
        "$.account or $.missing",
        "$.actor and $.a == 1 or $.b == 2",
        "parse_int($.actor) > 0 or true",
        "$.actor == 'alice' or parse_int($.actor) > 0",
        "$.actor != null and dict(a=1)",
        "dict(a=1) or true",
        "true or dict(a=1)",
        "false or dict(a=1)",
        "$.a == 1 and $.b == 2 or $.actor == 'alice'",
        "($.a == 1 or $.actor == 'alice') and $.actor != null",
      })
  void clauseByClauseVerdictMatchesWholeExpression(String expression) {
    RecordFleakData record = (RecordFleakData) FleakData.wrap(Map.of("actor", "alice"));
    EvalExpressionParser parser =
        (EvalExpressionParser) AntlrUtils.parseInput(expression, AntlrUtils.GrammarType.EVAL);
    CompiledExpression wholeExpression = ExpressionCompiler.compile(parser.language(), null);
    boolean wholeExpressionHolds;
    try {
      wholeExpressionHolds =
          wholeExpression.evaluate(record) instanceof BooleanPrimitiveFleakData value
              && value.isTrueValue();
    } catch (Exception e) {
      wholeExpressionHolds = false;
    }
    assertEquals(wholeExpressionHolds, passesAssertion(expression));
  }

  @Test
  void compoundFilterDropsRecordWithoutError() {
    AssertionCommand filterCommand =
        (AssertionCommand)
            new AssertionCommandFactory(false).createCommand("my_node", TestUtils.JOB_CONTEXT);
    filterCommand.parseAndValidateArg(
        Map.of("expression", "$.actor != null and $.account != null"));
    RecordFleakData record = (RecordFleakData) FleakData.wrap(Map.of("actor", "alice"));
    filterCommand.initialize(metricClientProvider);
    ScalarCommand.ProcessResult processResult =
        filterCommand.process(List.of(record), "test_user", filterCommand.getExecutionContext());

    assertTrue(processResult.getOutput().isEmpty());
    assertTrue(processResult.getFailureEvents().isEmpty());
    verify(errorCounter, never()).increase(any());
  }

  private String failAssertion(String expression) {
    ScalarCommand.ProcessResult processResult = processResultOf(expression);
    assertTrue(processResult.getOutput().isEmpty());
    return processResult.getFailureEvents().getFirst().errorMessage();
  }

  private boolean passesAssertion(String expression) {
    return processResultOf(expression).getFailureEvents().isEmpty();
  }

  private ScalarCommand.ProcessResult processResultOf(String expression) {
    AssertionCommand assertionCommand =
        (AssertionCommand)
            new AssertionCommandFactory(true).createCommand("my_node", TestUtils.JOB_CONTEXT);
    assertionCommand.parseAndValidateArg(Map.of("expression", expression));
    RecordFleakData record = (RecordFleakData) FleakData.wrap(Map.of("actor", "alice"));
    assertionCommand.initialize(metricClientProvider);
    return assertionCommand.process(
        List.of(record), "test_user", assertionCommand.getExecutionContext());
  }

  @Test
  public void process_NonBooleanExpression() {
    AssertionCommandFactory assertionCommandFactory = new AssertionCommandFactory(true);
    AssertionCommand assertionCommand =
        (AssertionCommand) assertionCommandFactory.createCommand("my_node", TestUtils.JOB_CONTEXT);
    assertionCommand.parseAndValidateArg(Map.of("expression", "dict(bar=$.foo)"));
    RecordFleakData r0 = (RecordFleakData) FleakData.wrap(Map.of("foo", 0));
    RecordFleakData r1 = (RecordFleakData) FleakData.wrap(Map.of("foo", 1));
    assert r0 != null;
    assert r1 != null;
    assertionCommand.initialize(metricClientProvider);
    var context = assertionCommand.getExecutionContext();
    ScalarCommand.ProcessResult processResult =
        assertionCommand.process(List.of(r0, r1), "test_user", context);

    assertTrue(processResult.getOutput().isEmpty());
    assertEquals(
        List.of(
            new ErrorOutput(r0, "assertion 'dict(bar=$.foo)' failed"),
            new ErrorOutput(r1, "assertion 'dict(bar=$.foo)' failed")),
        processResult.getFailureEvents());

    verify(inputMessageCounter, times(2)).increase(any());
    verify(outputMessageCounter, never()).increase(any());
    verify(errorCounter, times(2)).increase(any());
  }

  @Test
  public void process_filter() {
    AssertionCommandFactory assertionCommandFactory = new AssertionCommandFactory(false);
    AssertionCommand assertionCommand =
        (AssertionCommand) assertionCommandFactory.createCommand("my_node", TestUtils.JOB_CONTEXT);
    assertionCommand.parseAndValidateArg(Map.of("expression", "$.foo %2 == 0 "));
    RecordFleakData r0 = (RecordFleakData) FleakData.wrap(Map.of("foo", 0));
    RecordFleakData r1 = (RecordFleakData) FleakData.wrap(Map.of("foo", 1));

    assert r0 != null;
    assert r1 != null;
    assertionCommand.initialize(metricClientProvider);
    var context = assertionCommand.getExecutionContext();
    ScalarCommand.ProcessResult processResult =
        assertionCommand.process(List.of(r0, r1), "test_user", context);
    assertEquals(List.of(r0), processResult.getOutput());
    assertTrue(processResult.getFailureEvents().isEmpty());

    verify(inputMessageCounter, times(2)).increase(any());
    verify(outputMessageCounter).increase(any());
    verify(errorCounter, never()).increase(any());
  }

  @Test
  public void testFilterWithError() {
    // an expression that throws is reported as an error, not silently dropped as false
    AssertionCommandFactory assertionCommandFactory = new AssertionCommandFactory(false);
    AssertionCommand assertionCommand =
        (AssertionCommand) assertionCommandFactory.createCommand("my_node", TestUtils.JOB_CONTEXT);
    // $.foo is number, str_split() on it will cause issue
    assertionCommand.parseAndValidateArg(Map.of("expression", "str_split($.foo, '\\+') "));
    RecordFleakData r0 = (RecordFleakData) FleakData.wrap(Map.of("foo", 0));
    assert r0 != null;
    assertionCommand.initialize(metricClientProvider);
    var context = assertionCommand.getExecutionContext();
    ScalarCommand.ProcessResult processResult =
        assertionCommand.process(List.of(r0), "test_user", context);

    assertTrue(processResult.getOutput().isEmpty());
    assertEquals(1, processResult.getFailureEvents().size());
    ErrorOutput errorOutput = processResult.getFailureEvents().get(0);
    assertEquals(r0, errorOutput.inputEvent());
    assertTrue(
        errorOutput
            .errorMessage()
            .startsWith("filter expression 'str_split($.foo, '\\+')' failed: "),
        errorOutput.errorMessage());

    verify(inputMessageCounter, times(1)).increase(any());
    verify(outputMessageCounter, never()).increase(any());
    verify(errorCounter, times(1)).increase(any());
  }

  @Test
  public void testFilterWithUndefinedVariable() {
    // a bare identifier that no scope binds fails for every event: rejected at config validation
    // (FLE-2884), not at runtime
    AssertionCommandFactory assertionCommandFactory = new AssertionCommandFactory(false);
    AssertionCommand assertionCommand =
        (AssertionCommand) assertionCommandFactory.createCommand("my_node", TestUtils.JOB_CONTEXT);
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> assertionCommand.parseAndValidateArg(Map.of("expression", "asdasdasdasdasd")));
    assertEquals("expression: variable 'asdasdasdasdasd' is not defined", e.getMessage());
  }

  @Test
  public void testFilterWithNullResultIsDroppedWithoutError() {
    // a relational comparison on a missing field evaluates to null: documented drop, not an error
    AssertionCommandFactory assertionCommandFactory = new AssertionCommandFactory(false);
    AssertionCommand assertionCommand =
        (AssertionCommand) assertionCommandFactory.createCommand("my_node", TestUtils.JOB_CONTEXT);
    assertionCommand.parseAndValidateArg(Map.of("expression", "$.severity >= 3"));
    RecordFleakData r0 = (RecordFleakData) FleakData.wrap(Map.of("foo", 0));
    assert r0 != null;
    assertionCommand.initialize(metricClientProvider);
    var context = assertionCommand.getExecutionContext();
    ScalarCommand.ProcessResult processResult =
        assertionCommand.process(List.of(r0), "test_user", context);

    assertTrue(processResult.getOutput().isEmpty());
    assertTrue(processResult.getFailureEvents().isEmpty());
    verify(errorCounter, never()).increase(any());
  }
}
