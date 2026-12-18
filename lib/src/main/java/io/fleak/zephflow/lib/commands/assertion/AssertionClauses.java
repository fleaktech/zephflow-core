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

import io.fleak.zephflow.api.structure.BooleanPrimitiveFleakData;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.antlr.EvalExpressionParser;
import io.fleak.zephflow.lib.commands.eval.EvalExecutionContext;
import io.fleak.zephflow.lib.commands.eval.compiled.EvalContext;
import io.fleak.zephflow.lib.commands.eval.compiled.ExpressionCompiler;
import io.fleak.zephflow.lib.commands.eval.compiled.ExpressionNode;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.antlr.v4.runtime.ParserRuleContext;

final class AssertionClauses {

  private enum Join {
    SINGLE,
    AND,
    OR
  }

  private record Clause(String sourceText, ExpressionNode expression) {}

  private final String expressionText;
  private final Join join;
  private final List<Clause> clauses;
  private final boolean boundedDiagnostics;

  private AssertionClauses(
      String expressionText, Join join, List<Clause> clauses, boolean boundedDiagnostics) {
    this.expressionText = expressionText;
    this.join = join;
    this.clauses = clauses;
    this.boundedDiagnostics = boundedDiagnostics;
  }

  static AssertionClauses of(EvalExecutionContext evalContext) {
    EvalExpressionParser.ExpressionContext expression =
        evalContext.getLanguageContext().expression();
    String expressionText = sourceText(expression);
    boolean boundedDiagnostics = evalContext.getCompiledExpression().boundedDiagnostics();
    EvalExpressionParser.ConditionalOrContext conditionalOr = expression.conditionalOr();
    if (conditionalOr.conditionalAnd().size() > 1) {
      return new AssertionClauses(
          expressionText,
          Join.OR,
          compile(conditionalOr.conditionalAnd(), evalContext),
          boundedDiagnostics);
    }
    List<EvalExpressionParser.EqualityContext> andClauses =
        conditionalOr.conditionalAnd(0).equality();
    if (andClauses.size() > 1) {
      return new AssertionClauses(
          expressionText, Join.AND, compile(andClauses, evalContext), boundedDiagnostics);
    }
    Clause wholeExpression = new Clause(expressionText, evalContext.getCompiledExpression().root());
    return new AssertionClauses(
        expressionText, Join.SINGLE, List.of(wholeExpression), boundedDiagnostics);
  }

  private static List<Clause> compile(
      List<? extends ParserRuleContext> clauseContexts, EvalExecutionContext evalContext) {
    return clauseContexts.stream()
        .map(
            clauseContext ->
                new Clause(
                    sourceText(clauseContext),
                    ExpressionCompiler.compileSubexpression(
                            clauseContext, evalContext.getPythonExecutor())
                        .root()))
        .toList();
  }

  Optional<String> failureMessage(RecordFleakData event) {
    EvalContext evaluationContext = EvalContext.create(event, false, boundedDiagnostics);
    if (join == Join.SINGLE) {
      return holdsIgnoringErrors(clauses.getFirst(), evaluationContext)
          ? Optional.empty()
          : Optional.of(failed(""));
    }
    for (Clause clause : clauses) {
      FleakData value;
      try {
        value = clause.expression().evaluate(evaluationContext);
      } catch (Exception e) {
        String reason = Objects.requireNonNullElse(e.getMessage(), e.getClass().getSimpleName());
        return Optional.of(failed(": '" + clause.sourceText() + "' raised: " + reason));
      }
      if (value != null && !(value instanceof BooleanPrimitiveFleakData)) {
        return Optional.of(failed(": '" + clause.sourceText() + "' is not a boolean"));
      }
      boolean clauseHolds = value != null && value.isTrueValue();
      if (join == Join.OR && clauseHolds) {
        return Optional.empty();
      }
      if (join == Join.AND && !clauseHolds) {
        return Optional.of(failed(": '" + clause.sourceText() + "' is false"));
      }
    }
    return join == Join.OR ? Optional.of(failed(": no clause is true")) : Optional.empty();
  }

  private static boolean holdsIgnoringErrors(Clause clause, EvalContext evaluationContext) {
    try {
      return clause.expression().evaluate(evaluationContext)
              instanceof BooleanPrimitiveFleakData value
          && value.isTrueValue();
    } catch (Exception e) {
      return false;
    }
  }

  private String failed(String reason) {
    return "assertion '" + expressionText + "' failed" + reason;
  }
}
