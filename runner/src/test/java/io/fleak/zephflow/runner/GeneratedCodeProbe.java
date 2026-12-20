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
import static org.mockito.Mockito.mockStatic;

import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.lib.commands.eval.compiled.EvalContext;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.mockito.MockedStatic;

/**
 * Observe calls into the real hidden class, including when a source uses different worker threads.
 */
final class GeneratedCodeProbe implements AutoCloseable {
  enum Mode {
    ORIGINAL,
    GRID_STANDARD,
    GRID_COMPILED;

    boolean execute(DagExecutor executor, Path stats, Path control, boolean expectsInput)
        throws Exception {
      if (this == ORIGINAL) return executor.executeDagWithRunFiles(stats, control);
      executor.jobConfig().setService("grid");
      executor.jobConfig().getDagDefinition().setCompiledDagEnabled(this == GRID_COMPILED);
      try (var probe = new GeneratedCodeProbe()) {
        try {
          return executor.executeDagWithRunFiles(stats, control);
        } finally {
          if (expectsInput) probe.assertMode(this == GRID_COMPILED);
          else assertEquals(this == GRID_COMPILED ? 1 : 0, probe.compilations.get());
        }
      }
    }
  }

  /** Existing command fixtures with no FEEL expressions still exercise generated routing. */
  static NoSourceDagRunner runner(
      boolean compiled,
      List<Edge> edges,
      Dag<OperatorCommand> dag,
      MetricClientProvider metrics,
      DagRunCounters counters,
      boolean useDlq) {
    if (!compiled) return new NoSourceDagRunner(edges, dag, metrics, counters, useDlq);
    try {
      DagProgram program =
          DagProgramCompiler.compile(edges.getFirst().getFrom(), edges, dag, List.of());
      assertTrue(program.code().getClass().isHidden());
      return new NoSourceDagRunner(program, edges, dag, metrics, counters, useDlq);
    } catch (Exception failure) {
      throw new AssertionError("Could not compile routing", failure);
    }
  }

  final AtomicInteger compilations = new AtomicInteger();
  final AtomicInteger routes = new AtomicInteger();
  final AtomicInteger evaluations = new AtomicInteger();
  boolean emitsDirectMerge;
  boolean emitsLiteralCleanup;
  private final MockedStatic<InMemoryJavaCompiler> compiler =
      mockStatic(InMemoryJavaCompiler.class);

  GeneratedCodeProbe() {
    compiler
        .when(() -> InMemoryJavaCompiler.compile(anyString(), any(Object[].class)))
        .thenAnswer(
            invocation -> {
              compilations.incrementAndGet();
              String source = invocation.getArgument(0);
              emitsDirectMerge = source.contains("mergePayload(");
              emitsLiteralCleanup = source.contains("cleanRecord(");
              return observe((DagProgram.Code) invocation.callRealMethod());
            });
  }

  private DagProgram.Code observe(DagProgram.Code generated) {
    assertTrue(generated.getClass().isHidden());
    return new DagProgram.Code(generated.constants) {
      @Override
      int[] dispatch(int parent) {
        routes.incrementAndGet();
        return generated.dispatch(parent);
      }

      @Override
      FleakData evaluate(int position, EvalContext context) {
        evaluations.incrementAndGet();
        return generated.evaluate(position, context);
      }
    };
  }

  void assertMode(boolean compiled) {
    assertEquals(compiled ? 1 : 0, compilations.get());
    assertEquals(compiled, routes.get() > 0);
  }

  @Override
  public void close() {
    compiler.close();
  }
}
