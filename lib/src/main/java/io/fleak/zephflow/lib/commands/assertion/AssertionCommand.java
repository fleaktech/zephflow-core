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

import static io.fleak.zephflow.lib.utils.MiscUtils.COMMAND_NAME_ASSERTION;
import static io.fleak.zephflow.lib.utils.MiscUtils.getCallingUserTagAndEventTags;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.BooleanPrimitiveFleakData;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.eval.EvalCommand;
import io.fleak.zephflow.lib.commands.eval.EvalCommandDto;
import io.fleak.zephflow.lib.commands.eval.EvalExecutionContext;
import java.util.List;
import java.util.Map;
import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.misc.Interval;

/** Created by bolei on 11/12/24 */
public class AssertionCommand extends ScalarCommand {
  protected AssertionCommand(
      String nodeId,
      JobContext jobContext,
      ConfigParser configParser,
      ConfigValidator configValidator) {
    super(nodeId, jobContext, configParser, configValidator);
  }

  @Override
  protected ExecutionContext createExecutionContext(
      MetricClientProvider metricClientProvider,
      JobContext jobContext,
      CommandConfig commandConfig,
      String nodeId) {
    // Reuse shared helper from EvalCommand
    return EvalCommand.createEvalExecutionContext(
        metricClientProvider, jobContext, commandConfig, nodeId, commandName());
  }

  @Override
  protected List<RecordFleakData> processOneEvent(
      RecordFleakData event, String callingUser, ExecutionContext context) {
    Map<String, String> callingUserTagAndEventTags =
        getCallingUserTagAndEventTags(callingUser, event);
    EvalExecutionContext evalContext = (EvalExecutionContext) context;
    evalContext.getInputMessageCounter().increase(callingUserTagAndEventTags);
    FleakData fleakData = new BooleanPrimitiveFleakData(false);
    try {
      fleakData = evalContext.getCompiledExpression().evaluate(event);
    } catch (Exception e) {
      if (!evalContext.isAssertion()) {
        // a filter that cannot be evaluated is an error, not a silent drop: otherwise a broken
        // expression drops every record while the node reports zero errors
        evalContext.getErrorCounter().increase(callingUserTagAndEventTags);
        throw new IllegalArgumentException(
            "filter expression '"
                + expressionSourceText(evalContext)
                + "' failed: "
                + e.getMessage(),
            e);
      }
      // in assertion mode the exception evaluates to false and fails the assertion below
    }

    if (fleakData instanceof BooleanPrimitiveFleakData b && b.isTrueValue()) {
      evalContext.getOutputMessageCounter().increase(callingUserTagAndEventTags);
      return List.of(event);
    }

    if (!evalContext.isAssertion()) {
      return List.of();
    }
    evalContext.getErrorCounter().increase(callingUserTagAndEventTags);
    throw new IllegalArgumentException(
        "assertion '" + expressionSourceText(evalContext) + "' failed");
  }

  // getText() joins tokens and loses the skipped whitespace, so read the original source span
  private static String expressionSourceText(EvalExecutionContext evalContext) {
    ParserRuleContext expression = evalContext.getLanguageContext().expression();
    Token start = expression.getStart();
    Token stop = expression.getStop();
    return start.getInputStream().getText(Interval.of(start.getStartIndex(), stop.getStopIndex()));
  }

  @Override
  public String commandName() {
    return COMMAND_NAME_ASSERTION;
  }

  public static boolean isExpressionFilter(OperatorCommand command) {
    return command instanceof AssertionCommand assertionCommand
        && !assertionCommand.config().assertion()
        && !assertionCommand.config().notMatched();
  }

  public static boolean isNotMatchedFilter(OperatorCommand command) {
    return command instanceof AssertionCommand assertionCommand
        && assertionCommand.config().notMatched();
  }

  private EvalCommandDto.Config config() {
    return (EvalCommandDto.Config) commandConfig;
  }
}
