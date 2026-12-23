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

import static io.fleak.zephflow.lib.utils.MiscUtils.EVENT_TAG_FIELD;

import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.structure.ArrayFleakData;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.assertion.AssertionExecutionContext;
import io.fleak.zephflow.lib.commands.eval.EvalExecutionContext;
import io.fleak.zephflow.lib.commands.eval.compiled.CompiledExpression;
import io.fleak.zephflow.lib.commands.eval.compiled.EvalContext;
import io.fleak.zephflow.lib.commands.eval.compiled.nodes.FunctionCallNode;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * One task's generated routes and expressions. Only the runner owns commands and their lifetime.
 */
record DagProgram(
    Code code, Map<String, Integer> positions, List<Target> targets, int specialized) {

  int[] dispatch(String nodeId) {
    return code.dispatch(positions.get(nodeId));
  }

  record Target(Node<OperatorCommand> node, List<Edge> outgoing, CompiledExpression expression) {
    // The command can be reinitialized. Always borrow the live context for this visit only.
    ExecutionContext context(ExecutionContext current) {
      if (expression == null) return current;
      if (current instanceof AssertionExecutionContext assertion) {
        return assertion.withEvalContext(borrow(assertion.evalContext()));
      }
      return borrow((EvalExecutionContext) current);
    }

    private EvalExecutionContext borrow(EvalExecutionContext eval) {
      return new EvalExecutionContext(
          eval.getInputMessageCounter(),
          eval.getOutputMessageCounter(),
          eval.getErrorCounter(),
          eval.getLanguageContext(),
          eval.isAssertion(),
          eval.getPythonExecutor(),
          expression);
    }
  }

  /** The hidden class contains only fixed Java operations and numeric references into task data. */
  abstract static class Code {
    final Object[] constants;

    Code(Object[] constants) {
      this.constants = constants;
    }

    abstract int[] dispatch(int parent);

    abstract FleakData evaluate(int position, EvalContext context);

    static FleakData field(FleakData value, String name) {
      return value instanceof RecordFleakData record ? record.getPayload().get(name) : null;
    }

    static boolean truth(FleakData value) {
      return value != null && value.isTrueValue();
    }

    static FleakData call(FunctionCallNode call, EvalContext context, FleakData... values) {
      return call.function()
          .evaluateCompiledEager(context, Arrays.asList(values), call.originalCtx());
    }

    // Mirror DictMergeFunction's map construction without unwrapping valid records to format
    // errors.
    // Both operands have already been evaluated. Let the original function report bad arguments.
    static FleakData merge(
        FunctionCallNode call, EvalContext context, FleakData base, FleakData patch) {
      if ((base != null && !(base instanceof RecordFleakData))
          || (patch != null && !(patch instanceof RecordFleakData))) {
        return call(call, context, base, patch);
      }
      return new RecordFleakData(mergePayload(base, patch));
    }

    static Map<String, FleakData> mergePayload(FleakData base, FleakData patch) {
      Map<String, FleakData> payload = new HashMap<>();
      if (base instanceof RecordFleakData record) payload.putAll(record.getPayload());
      if (patch != null) payload.putAll(patch.getPayload());
      return payload;
    }

    // The merge already validated the record. Avoid unwrapping it just to format an error.
    static RecordFleakData cleanRecord(
        RecordFleakData record, FleakData[] exclusions, boolean reuse, boolean root) {
      var fields = record.getPayload();
      var result = root || !reuse ? new HashMap<String, FleakData>() : null;
      for (var entry : fields.entrySet()) {
        String key = entry.getKey();
        FleakData value = entry.getValue();
        boolean remove = matches(value, exclusions);
        // A sink renders nested metric tags as strings, so their order is significant.
        boolean share = reuse && !(root && EVENT_TAG_FIELD.equals(key));
        FleakData child = remove ? null : cleanValue(value, exclusions, share);
        if (result == null) {
          if (!remove && child == value) continue;
          result = new HashMap<>();
          for (var previous : fields.entrySet()) {
            if (Objects.equals(previous.getKey(), key)) break;
            result.put(previous.getKey(), previous.getValue());
          }
        }
        if (!remove) result.put(key, child);
      }
      return result == null ? record : new RecordFleakData(result);
    }

    private static FleakData cleanValue(FleakData value, FleakData[] exclusions, boolean reuse) {
      if (value instanceof RecordFleakData record)
        return cleanRecord(record, exclusions, reuse, false);
      if (!(value instanceof ArrayFleakData array)) return value;
      var items = array.getArrayPayload();
      var result = reuse ? null : new ArrayFleakData();
      for (int i = 0; i < items.size(); i++) {
        var item = items.get(i);
        boolean remove = matches(item, exclusions);
        FleakData child = remove ? null : cleanValue(item, exclusions, reuse);
        if (result == null) {
          if (!remove && child == item) continue;
          result = new ArrayFleakData(items.subList(0, i));
        }
        if (!remove) result.getArrayPayload().add(child);
      }
      return result == null ? array : result;
    }

    private static boolean matches(FleakData value, FleakData[] exclusions) {
      for (var exclusion : exclusions) {
        if (Objects.equals(value, exclusion)) return true;
      }
      return false;
    }
  }
}
