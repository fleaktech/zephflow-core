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

import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.eval.compiled.ExpressionNode;
import io.fleak.zephflow.lib.commands.eval.compiled.nodes.*;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

/**
 * Emits Java from the validated FEEL tree. All workflow values stay in the task's constant pool.
 */
final class ExpressionCode {
  // Bound recursive generation and the size of any one method before invoking javac.
  private static final int MAX_DEPTH = 64;
  private static final int MAX_NODES_PER_EXPRESSION = 1024;
  private static final int MAX_CONSTANTS = 16384;

  private final List<Object> constants = new ArrayList<>();
  private final StringBuilder methods = new StringBuilder();
  private final boolean optimizeRecords;
  private boolean reuseChildren;
  private int constantCount;
  private int nextMethod;
  private int remaining;

  ExpressionCode(boolean optimizeRecords) {
    this.optimizeRecords = optimizeRecords;
  }

  Object[] constants() {
    return constants.toArray();
  }

  String methods() {
    return methods.toString();
  }

  // A root with no supported operation should keep the command's ordinary expression.
  String generate(ExpressionNode root, boolean reuseChildren) {
    this.reuseChildren = reuseChildren;
    remaining = MAX_NODES_PER_EXPRESSION;
    String expression = emit(root, 0);
    // Keep each rule out of the dispatch method, which can serve many nodes.
    return expression == null ? null : helper("return " + expression + ";\n");
  }

  private String constant(String type, Object value) {
    // Grouping literal exclusions into one array must not bypass the task's constant limit.
    constantCount += value instanceof FleakData[] values ? values.length : 1;
    if (constantCount > MAX_CONSTANTS) throw new DagProgramCompiler.LimitExceeded();
    int index = constants.size();
    constants.add(value);
    return "((" + type + ") constants[" + index + "])";
  }

  private String value(ExpressionNode node, int depth) {
    String generated = emit(node, depth);
    return generated != null ? generated : constant("ExpressionNode", node) + ".evaluate(context)";
  }

  private void countNodes(int depth, int count) {
    if (depth > MAX_DEPTH || (remaining -= count) < 0) throw new DagProgramCompiler.LimitExceeded();
  }

  private String emit(ExpressionNode node, int depth) {
    countNodes(depth, 1);
    int child = depth + 1;
    return switch (node) {
      case LiteralNode literal -> constant("FleakData", literal.value());
      case VariableNode variable -> "$".equals(variable.name()) ? "context.getRootData()" : null;
      case PathSelectNode path -> fields(null, path.steps(), child);
      case PrimaryWithStepsNode path -> fields(path.primary(), path.steps(), child);
      case LogicalAndNode and -> logical(and.left(), "&&", and.right(), child);
      case LogicalOrNode or -> logical(or.left(), "||", or.right(), child);
      case UnaryOpNode unary ->
          constant("UnaryOpNode", unary)
              + ".evaluator().evaluate("
              + value(unary.operand(), child)
              + ")";
      case BinaryOpNode binary ->
          constant("BinaryOpNode", binary)
              + ".evaluator().evaluate("
              + value(binary.left(), child)
              + ", "
              + value(binary.right(), child)
              + ")";
      case CaseNode conditional -> conditional(conditional, child);
      case DictNode dictionary -> dictionary(dictionary, child);
      case FunctionCallNode call -> function(call, child);
      default -> null;
    };
  }

  private String logical(ExpressionNode left, String operator, ExpressionNode right, int depth) {
    return "new BooleanPrimitiveFleakData(truth("
        + value(left, depth)
        + ") "
        + operator
        + " truth("
        + value(right, depth)
        + "))";
  }

  private String fields(ExpressionNode primary, List<StepNode> steps, int depth) {
    if (steps.stream().anyMatch(step -> !(step instanceof FieldAccessStepNode))) return null;
    countNodes(depth + steps.size(), steps.size());
    String result =
        primary == null ? "context.getRootData()" : value(primary, depth + steps.size());
    for (StepNode step : steps) {
      result =
          "field("
              + result
              + ", "
              + constant("String", ((FieldAccessStepNode) step).fieldName())
              + ")";
    }
    return result;
  }

  private String helper(CharSequence body) {
    String name = "part" + nextMethod++;
    methods
        .append("private FleakData ")
        .append(name)
        .append("(EvalContext context) {\n")
        .append(body)
        .append("}\n");
    return name + "(context)";
  }

  private String conditional(CaseNode conditional, int depth) {
    var body = new StringBuilder();
    for (var clause : conditional.whenClauses()) {
      body.append("if (truth(")
          .append(value(clause.condition(), depth))
          .append(")) return ")
          .append(value(clause.result(), depth))
          .append(";\n");
    }
    body.append("return ").append(value(conditional.elseResult(), depth)).append(";\n");
    return helper(body);
  }

  private String dictionary(DictNode dictionary, int depth) {
    var body = new StringBuilder("var payload = new HashMap<String, FleakData>();\n");
    appendFields(body, dictionary, depth);
    body.append("return new RecordFleakData(payload);\n");
    return helper(body);
  }

  private void appendFields(StringBuilder body, DictNode dictionary, int depth) {
    for (var pair : dictionary.kvPairs()) {
      body.append("payload.put(")
          .append(constant("String", pair.key()))
          .append(", ")
          .append(value(pair.valueNode(), depth))
          .append(");\n");
    }
  }

  private static boolean isMerge(ExpressionNode node) {
    return node instanceof FunctionCallNode call
        && call.functionName().equals("dict_merge")
        && call.argNodes().size() == 2
        && call.argNodes().get(1) instanceof DictNode;
  }

  private String function(FunctionCallNode call, int depth) {
    var arguments = call.argNodes();
    var signature = call.function().getSignature();
    // Lazy functions own scope and short-circuiting. An arity error must precede argument
    // evaluation.
    if (call.function().isLazyEvaluation()
        || arguments.size() < signature.minArgs()
        || (signature.maxArgs() >= 0 && arguments.size() > signature.maxArgs())) return null;
    boolean merge = isMerge(call);
    if (optimizeRecords && merge) return merge(call, depth);
    if (optimizeRecords
        && call.functionName().equals("dict_remove_values")
        && isMerge(arguments.getFirst())
        && arguments.subList(1, arguments.size()).stream()
            .allMatch(LiteralNode.class::isInstance)) {
      var merged = value(arguments.getFirst(), depth);
      countNodes(depth, arguments.size() - 1);
      var exclusions = new FleakData[arguments.size() - 1];
      for (int i = 1; i < arguments.size(); i++) {
        exclusions[i - 1] = ((LiteralNode) arguments.get(i)).value();
      }
      // Only a cleanup returning the entire Eval result has no further expression consumers.
      return "cleanRecord((RecordFleakData) "
          + merged
          + ", "
          + constant("FleakData[]", exclusions)
          + ", "
          + (reuseChildren && depth == 1)
          + ", true)";
    }
    var result = new StringBuilder(merge ? "merge(" : "call(");
    result.append(constant("FunctionCallNode", call)).append(", context");
    for (var argument : arguments) result.append(", ").append(value(argument, depth));
    return result.append(")").toString();
  }

  private String merge(FunctionCallNode call, int depth) {
    String base = value(call.argNodes().getFirst(), depth);
    var patch = (DictNode) call.argNodes().get(1);
    countNodes(depth, 1);
    // Reproduce DictNode's map construction once. The original putAll order is observable
    // when a later expression turns the record into a string.
    var keys = new HashMap<String, FleakData>();
    for (var pair : patch.kvPairs()) keys.put(pair.key(), null);
    var body =
        new StringBuilder("FleakData base = ")
            .append(base)
            .append(";\nvar payload = mergePayload(base, ")
            .append(constant("RecordFleakData", new RecordFleakData(keys)))
            .append(");\n");
    appendFields(body, patch, depth + 1);
    // Eager calls evaluate every field before reporting an invalid base.
    body.append("var result = new RecordFleakData(payload);\n")
        .append("return base == null || base instanceof RecordFleakData ? result : call(")
        .append(constant("FunctionCallNode", call))
        .append(", context, base, result);\n");
    return helper(body);
  }
}
