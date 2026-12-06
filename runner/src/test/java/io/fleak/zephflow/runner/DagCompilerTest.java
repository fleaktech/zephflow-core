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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition;
import java.util.*;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.Test;

class DagCompilerTest {

  @Test
  void compilationFailureReportsNodeAndReasonWithoutNodeArguments() {
    String secret = "private-bearer-token";
    CommandFactory factory = mock(CommandFactory.class);
    OperatorCommand command = mock(OperatorCommand.class);
    when(factory.commandType()).thenReturn(CommandType.INTERMEDIATE_COMMAND);
    when(factory.createCommand(anyString(), any())).thenReturn(command);
    doThrow(new IllegalArgumentException("lookup url is required"))
        .when(command)
        .parseAndValidateArg(any());
    var definition =
        AdjacencyListDagDefinition.builder()
            .jobContext(JobContext.builder().otherProperties(new HashMap<>()).build())
            .dag(
                List.of(
                    AdjacencyListDagDefinition.DagNode.builder()
                        .id("enrich")
                        .commandName("enrichment")
                        .config(Map.of("authorization", "Bearer " + secret))
                        .build()))
            .build();

    List<LogEvent> logs = new ArrayList<>();
    Logger logger = (Logger) LogManager.getLogger(DagCompiler.class);
    AbstractAppender appender =
        new AbstractAppender(
            "dag-compiler-test",
            null,
            PatternLayout.createDefaultLayout(),
            false,
            Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            logs.add(event.toImmutable());
          }
        };
    appender.start();
    logger.addAppender(appender);
    try {
      DagCompilationException failure =
          assertThrows(
              DagCompilationException.class,
              () -> new DagCompiler(Map.of("enrichment", factory)).compile(definition, true));

      assertEquals(
          "failed to compile DAG node: enrich (enrichment), reason: lookup url is required",
          failure.getMessage());
      assertEquals(
          List.of(
              "dag compilation error at node enrich (enrichment), reason: lookup url is required"),
          logs.stream().map(event -> event.getMessage().getFormattedMessage()).toList());
    } finally {
      logger.removeAppender(appender);
      appender.stop();
    }
  }
}
