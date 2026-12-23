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

import static io.fleak.zephflow.lib.utils.AntlrUtils.sourceText;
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
import java.util.Optional;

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
    EvalExecutionContext evalContext =
        EvalCommand.createEvalExecutionContext(
            metricClientProvider, jobContext, commandConfig, nodeId, commandName());
    if (!evalContext.isAssertion()) {
      return evalContext;
    }
    try {
      return new AssertionExecutionContext(evalContext, AssertionClauses.of(evalContext));
    } catch (RuntimeException | Error primary) {
      try {
        evalContext.close();
      } catch (Exception cleanup) {
        primary.addSuppressed(cleanup);
      }
      throw primary;
    }
  }

  @Override
  protected List<RecordFleakData> processOneEvent(
      RecordFleakData event, String callingUser, ExecutionContext context) {
    Map<String, String> callingUserTagAndEventTags =
        getCallingUserTagAndEventTags(callingUser, event);
    if (context instanceof AssertionExecutionContext assertionContext) {
      return assertOneEvent(event, callingUserTagAndEventTags, assertionContext);
    }
    return filterOneEvent(event, callingUserTagAndEventTags, (EvalExecutionContext) context);
  }

  private static List<RecordFleakData> assertOneEvent(
      RecordFleakData event,
      Map<String, String> callingUserTagAndEventTags,
      AssertionExecutionContext assertionContext) {
    EvalExecutionContext evalContext = assertionContext.evalContext();
    evalContext.getInputMessageCounter().increase(callingUserTagAndEventTags);
    Optional<String> failureMessage =
        assertionContext
            .clauses()
            .failureMessage(event, evalContext.getCompiledExpression().root());
    if (failureMessage.isEmpty()) {
      evalContext.getOutputMessageCounter().increase(callingUserTagAndEventTags);
      return List.of(event);
    }
    evalContext.getErrorCounter().increase(callingUserTagAndEventTags);
    throw new IllegalArgumentException(failureMessage.get());
  }

  private static List<RecordFleakData> filterOneEvent(
      RecordFleakData event,
      Map<String, String> callingUserTagAndEventTags,
      EvalExecutionContext evalContext) {
    evalContext.getInputMessageCounter().increase(callingUserTagAndEventTags);
    FleakData fleakData;
    try {
      fleakData = evalContext.getCompiledExpression().evaluate(event);
    } catch (Exception e) {
      // a filter that cannot be evaluated is an error, not a silent drop: otherwise a broken
      // expression drops every record while the node reports zero errors
      evalContext.getErrorCounter().increase(callingUserTagAndEventTags);
      throw new IllegalArgumentException(
          "filter expression '"
              + sourceText(evalContext.getLanguageContext().expression())
              + "' failed: "
              + e.getMessage(),
          e);
    }
    if (fleakData instanceof BooleanPrimitiveFleakData b && b.isTrueValue()) {
      evalContext.getOutputMessageCounter().increase(callingUserTagAndEventTags);
      return List.of(event);
    }
    return List.of();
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
