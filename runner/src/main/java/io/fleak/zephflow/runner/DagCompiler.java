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

import static io.fleak.zephflow.lib.utils.MiscUtils.COMMAND_NAME_FILTER;

import io.fleak.zephflow.api.CommandFactory;
import io.fleak.zephflow.api.CommandType;
import io.fleak.zephflow.api.ConfigurationValidationException;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.lib.commands.assertion.AssertionCommand;
import io.fleak.zephflow.runner.dag.*;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import lombok.extern.slf4j.Slf4j;

/** Created by bolei on 3/4/25 */
@Slf4j
public record DagCompiler(Map<String, CommandFactory> commandFactoryMap) {

  public Dag<OperatorCommand> compile(
      AdjacencyListDagDefinition adjacencyListDagDefinition, boolean checkConnected) {
    NodesEdgesDagDefinition nodesEdgesDagDefinition =
        NodesEdgesDagDefinition.fromAdjacencyListDagDefinition(adjacencyListDagDefinition);
    var rawDag = nodesEdgesDagDefinition.getDag();
    var jobContext = nodesEdgesDagDefinition.getJobContext();

    Predicate<Node<RawDagNode>> rawSourceNodePredicate =
        n -> {
          String commandName = n.getNodeContent().getCommandName();
          CommandFactory commandFactory = getCommandFactory(n.getId(), commandName);
          return commandFactory.commandType() == CommandType.SOURCE;
        };

    Predicate<Node<RawDagNode>> rawSinkNodePredicate =
        n -> {
          String commandName = n.getNodeContent().getCommandName();
          CommandFactory commandFactory = getCommandFactory(n.getId(), commandName);
          return commandFactory.commandType() == CommandType.SINK;
        };

    // Validate the DAG structure
    try {
      rawDag.validate(checkConnected, rawSourceNodePredicate, rawSinkNodePredicate);
    } catch (DagCompilationException e) {
      throw e; // preserve original error type (e.g., UNKNOWN_COMMAND)
    } catch (Exception e) {
      throw new DagCompilationException(
          DagCompilationException.ErrorType.VALIDATION_FAILED,
          null,
          null,
          "Dag validation failed: " + e.getMessage(),
          e);
    }

    // Compile nodes
    List<Node<OperatorCommand>> compiledNodes =
        rawDag.getNodes().stream()
            .map(
                n -> {
                  RawDagNode rdn = n.getNodeContent();
                  try {
                    CommandFactory commandFactory =
                        getCommandFactory(n.getId(), rdn.getCommandName());

                    OperatorCommand command = commandFactory.createCommand(n.getId(), jobContext);
                    command.parseAndValidateArg(n.getNodeContent().getArg());
                    return Node.<OperatorCommand>builder()
                        .nodeContent(command)
                        .id(n.getId())
                        .build();
                  } catch (ConfigurationValidationException failure) {
                    throw compilationFailure(n, jobContext, failure.originalFailure());
                  } catch (Exception failure) {
                    throw compilationFailure(n, jobContext, failure);
                  }
                })
            .toList();

    // Compile edges (now simpler without conditions)
    List<Edge> compiledEdges =
        rawDag.getEdges().stream()
            .map(e -> Edge.builder().from(e.getFrom()).to(e.getTo()).build())
            .toList();

    Dag<OperatorCommand> dag = new Dag<>(compiledNodes, compiledEdges);
    validateNotMatchedFilters(dag);
    return dag;
  }

  private static void validateNotMatchedFilters(Dag<OperatorCommand> dag) {
    for (Node<OperatorCommand> node : dag.getNodes()) {
      if (!AssertionCommand.isNotMatchedFilter(node.getNodeContent())) {
        continue;
      }
      List<Edge> upstreamEdges = dag.upstreamEdges(node.getId());
      if (upstreamEdges.size() > 1) {
        throw notMatchedFilterFailure(node, "must have exactly one upstream node");
      }
      List<OperatorCommand> siblings = siblingCommands(dag, upstreamEdges);
      if (siblings.stream().filter(AssertionCommand::isNotMatchedFilter).count() > 1) {
        throw notMatchedFilterFailure(node, "must be the only not-matched filter of its upstream");
      }
      if (siblings.stream().noneMatch(AssertionCommand::isExpressionFilter)) {
        throw notMatchedFilterFailure(node, "needs a sibling filter with an expression");
      }
    }
  }

  private static List<OperatorCommand> siblingCommands(
      Dag<OperatorCommand> dag, List<Edge> upstreamEdges) {
    // entry nodes all receive the run input, so they are siblings of each other
    if (upstreamEdges.isEmpty()) {
      return dag.getEntryNodes().stream().map(Node::getNodeContent).toList();
    }
    return dag.downstreamEdges(upstreamEdges.getFirst().getFrom()).stream()
        .map(edge -> dag.lookupNode(edge.getTo()).getNodeContent())
        .toList();
  }

  private static DagCompilationException notMatchedFilterFailure(
      Node<OperatorCommand> node, String reason) {
    return new DagCompilationException(
        DagCompilationException.ErrorType.VALIDATION_FAILED,
        node.getId(),
        COMMAND_NAME_FILTER,
        "not-matched filter " + node.getId() + " " + reason,
        null);
  }

  private static DagCompilationException compilationFailure(
      Node<RawDagNode> node, JobContext jobContext, Exception e) {
    String commandName = node.getNodeContent().getCommandName();
    if (jobContext != null
        && jobContext.getOtherProperties() != null
        && Boolean.TRUE.equals(jobContext.getOtherProperties().get(JobContext.FLAG_BOUNDED_MODE))) {
      String failureType = e.getClass().getSimpleName();
      log.warn("bounded DAG compilation failed at node {}: {}", node.getId(), failureType);
      return new DagCompilationException(
          DagCompilationException.ErrorType.NODE_COMPILATION,
          node.getId(),
          commandName,
          "failed to compile DAG node " + node.getId() + ": " + failureType,
          null);
    }
    // config errors are expected user-input failures; the exception is wrapped
    // and rethrown for the caller to handle, so don't log at ERROR
    log.warn(
        "dag compilation error at node {} ({}), reason: {}",
        node.getId(),
        commandName,
        e.getMessage());
    return new DagCompilationException(
        DagCompilationException.ErrorType.NODE_COMPILATION,
        node.getId(),
        commandName,
        String.format(
            "failed to compile DAG node: %s (%s), reason: %s",
            node.getId(), commandName, e.getMessage()),
        e);
  }

  private CommandFactory getCommandFactory(String nodeId, String commandName) {
    CommandFactory commandFactory = commandFactoryMap.get(commandName);
    if (commandFactory == null) {
      throw new DagCompilationException(
          DagCompilationException.ErrorType.UNKNOWN_COMMAND,
          nodeId,
          commandName,
          "unknown command: " + commandName,
          null);
    }
    return commandFactory;
  }
}
