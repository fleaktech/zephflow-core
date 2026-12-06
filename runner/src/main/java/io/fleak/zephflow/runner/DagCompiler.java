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

import io.fleak.zephflow.api.CommandFactory;
import io.fleak.zephflow.api.CommandType;
import io.fleak.zephflow.api.ConfigurationValidationException;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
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

    return new Dag<>(compiledNodes, compiledEdges);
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
