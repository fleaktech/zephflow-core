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

import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.lib.antlr.EvalExpressionBaseListener;
import io.fleak.zephflow.lib.antlr.EvalExpressionParser;
import io.fleak.zephflow.lib.commands.assertion.AssertionCommand;
import io.fleak.zephflow.lib.commands.azureblobsink.AzureBlobSinkCommand;
import io.fleak.zephflow.lib.commands.azureeventhubsink.AzureEventHubSinkCommand;
import io.fleak.zephflow.lib.commands.eval.EvalCommand;
import io.fleak.zephflow.lib.commands.eval.compiled.CompiledExpression;
import io.fleak.zephflow.lib.commands.eval.compiled.ExpressionCompiler;
import io.fleak.zephflow.lib.commands.eval.compiled.ExpressionNode;
import io.fleak.zephflow.lib.commands.kafkasink.KafkaSinkCommand;
import io.fleak.zephflow.lib.commands.kinesis.KinesisSinkCommand;
import io.fleak.zephflow.lib.commands.pubsubsink.PubSubSinkCommand;
import io.fleak.zephflow.lib.commands.s3.S3SinkCommand;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sqssink.SqsSinkCommand;
import io.fleak.zephflow.lib.commands.stdout.StdOutSinkCommand;
import io.fleak.zephflow.lib.utils.AntlrUtils;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition.DagNode;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import java.io.IOException;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.antlr.v4.runtime.tree.ParseTreeWalker;

/** Compiles only after ordinary DAG validation, before any command is initialized. */
final class DagProgramCompiler {
  // Keep the generated route table initializer below the JVM's 64 KiB method limit.
  private static final int MAX_ROUTE_SIZE = 3000;
  private static final int MAX_SOURCE_LENGTH = 1024 * 1024;
  // Only these built-ins can write the record directly as JSON. A plugin with the same
  // command name or encoding option need not treat its input the same way.
  private static final Set<Class<? extends SimpleSinkCommand<?>>> JSON_SINKS =
      Set.of(
          StdOutSinkCommand.class,
          KafkaSinkCommand.class,
          S3SinkCommand.class,
          AzureBlobSinkCommand.class,
          AzureEventHubSinkCommand.class,
          KinesisSinkCommand.class,
          PubSubSinkCommand.class,
          SqsSinkCommand.class);

  static final class LimitExceeded extends RuntimeException {}

  private DagProgramCompiler() {}

  static DagProgram compile(
      String sourceId, List<Edge> sourceEdges, Dag<OperatorCommand> dag, List<DagNode> definitions)
      throws IOException, ReflectiveOperationException, URISyntaxException {
    var nodes = dag.getNodes();
    if (nodes.size() + sourceEdges.size() + dag.getEdges().size() > MAX_ROUTE_SIZE) {
      throw new LimitExceeded();
    }
    Map<String, Integer> positions = new HashMap<>();
    for (int i = 0; i < nodes.size(); i++) positions.put(nodes.get(i).getId(), i);
    positions.put(sourceId, nodes.size());
    if (positions.size() != nodes.size() + 1)
      throw new IllegalArgumentException("Ambiguous node IDs");

    var configuration = new HashMap<String, DagNode>();
    boolean optimizeRecords = true;
    for (var definition : definitions) {
      configuration.put(definition.getId(), definition);
      // Sigma's dotted-path collision resolution can depend on field order anywhere upstream.
      if ("sigmadetect".equals(definition.getCommandName())) optimizeRecords = false;
    }
    var routes = new StringBuilder();
    var expressions = new ExpressionCode(optimizeRecords);
    var choices = new StringBuilder();
    var roots = new ExpressionNode[nodes.size()];
    int specialized = 0;
    for (int i = 0; i < nodes.size(); i++) {
      var node = nodes.get(i);
      var outgoing = dag.downstreamEdges(node.getId());
      appendRoute(routes, positions, outgoing);
      var root = expression(node.getNodeContent(), configuration.get(node.getId()));
      if (root == null) continue;
      boolean reuse =
          optimizeRecords
              && node.getNodeContent().getClass() == EvalCommand.class
              && outgoing.stream()
                  .allMatch(
                      edge -> writesPlainJson(dag, edge.getTo(), configuration.get(edge.getTo())));
      String generated = expressions.generate(root, reuse);
      if (generated == null) continue;
      roots[i] = root;
      specialized++;
      choices.append("case ").append(i).append(": return ").append(generated).append(";\n");
    }
    appendRoute(routes, positions, sourceEdges);
    String source =
        """
        package io.fleak.zephflow.runner;
        import io.fleak.zephflow.api.structure.*;
        import io.fleak.zephflow.lib.commands.eval.compiled.*;
        import io.fleak.zephflow.lib.commands.eval.compiled.nodes.*;
        import java.util.HashMap;
        final class GeneratedDag extends DagProgram.Code {
          private static final int[][] ROUTES = {%s};
          GeneratedDag(Object[] constants) { super(constants); }
          @Override int[] dispatch(int parent) { return ROUTES[parent]; }
          @Override FleakData evaluate(int position, EvalContext context) {
            switch (position) {
              %s
              default: throw new IllegalStateException("Unknown expression");
            }
          }
          %s
        }
        """
            .formatted(routes, choices, expressions.methods());
    if (source.length() > MAX_SOURCE_LENGTH) throw new LimitExceeded();
    var code = InMemoryJavaCompiler.compile(source, expressions.constants());

    // Create callbacks in the ordinary class loader. A generated hidden class has no public name.
    var targets = new ArrayList<DagProgram.Target>(nodes.size());
    for (int i = 0; i < nodes.size(); i++) {
      var node = nodes.get(i);
      var expression = roots[i] == null ? null : bind(code, i, roots[i]);
      targets.add(new DagProgram.Target(node, dag.downstreamEdges(node.getId()), expression));
    }
    return new DagProgram(code, Map.copyOf(positions), List.copyOf(targets), specialized);
  }

  private static boolean writesPlainJson(Dag<OperatorCommand> dag, String id, DagNode definition) {
    if (!dag.downstreamEdges(id).isEmpty()
        || !JSON_SINKS.contains(dag.lookupNode(id).getNodeContent().getClass())) return false;
    var config = definition.getConfig();
    // Key selectors can contain expressions. Compressed byte counts can depend on key order.
    if (config.get("partitionKeyFieldExpressionStr") != null
        || config.get("orderingKeyExpression") != null
        || config.get("messageGroupIdExpression") != null
        || config.get("deduplicationIdExpression") != null
        || !(config.get("encoding") instanceof Map<?, ?> encoding)
        || !(encoding.get("format") instanceof Map<?, ?> format)
        || !"json".equals(format.get("type"))) return false;
    // Kafka permits custom code to inspect the encoded bytes before delivery.
    if (config.get("properties") instanceof Map<?, ?> properties
        && (properties.containsKey("partitioner.class")
            || properties.containsKey("interceptor.classes")
            || properties.containsKey("value.serializer"))) return false;
    Object compression = encoding.get("compression");
    return compression == null || compression instanceof List<?> codecs && codecs.isEmpty();
  }

  // Encode the validated edge order (including duplicates) without embedding job text.
  private static void appendRoute(
      StringBuilder routes, Map<String, Integer> positions, List<Edge> outgoing) {
    routes.append('{');
    for (Edge edge : outgoing) routes.append(positions.get(edge.getTo())).append(',');
    routes.append("},\n");
  }

  private static CompiledExpression bind(
      DagProgram.Code code, int position, ExpressionNode original) {
    return new CompiledExpression(
        context ->
            context.lenient() ? original.evaluate(context) : code.evaluate(position, context));
  }

  private static ExpressionNode expression(OperatorCommand command, DagNode definition) {
    if (command.getClass() != EvalCommand.class && command.getClass() != AssertionCommand.class) {
      return null;
    }
    // A not-matched filter has no expression: routing alone decides what it keeps.
    if (AssertionCommand.isNotMatchedFilter(command)) return null;
    String text = (String) definition.getConfig().get("expression");
    var parser = (EvalExpressionParser) AntlrUtils.parseInput(text, AntlrUtils.GrammarType.EVAL);
    var language = parser.language();
    var python = new PythonCalls();
    ParseTreeWalker.DEFAULT.walk(python, language);
    return python.found ? null : ExpressionCompiler.compile(language, null).root();
  }

  // Never create a second Python executor or bind a Python call to a different parse tree.
  private static final class PythonCalls extends EvalExpressionBaseListener {
    boolean found;

    @Override
    public void enterGenericFunctionCall(EvalExpressionParser.GenericFunctionCallContext call) {
      if ("python".equals(call.IDENTIFIER().getText())) found = true;
    }
  }
}
