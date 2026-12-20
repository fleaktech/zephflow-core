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

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_TAG_NODE_ID;
import static io.fleak.zephflow.runner.DagProgramTest.node;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.eval.EvalCommandFactory;
import io.fleak.zephflow.lib.commands.noop.NoopCommandFactory;
import io.fleak.zephflow.lib.commands.stdout.StdOutSinkCommandFactory;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition.DagNode;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.stream.Stream;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

class DagExecutorProgramTest {
  private static final String SECRET = "private-literal-5167";
  private final SourceCommand source = mock(SourceCommand.class);
  private final Logger logger = (Logger) LogManager.getLogger(DagExecutor.class);
  private final Level originalLevel = logger.getLevel();
  private final List<String> messages = new ArrayList<>();
  private final AbstractAppender capture =
      new AbstractAppender("program", null, null, false, Property.EMPTY_ARRAY) {
        @Override
        public void append(LogEvent event) {
          messages.add(event.getMessage().getFormattedMessage());
          assertNull(event.getThrown());
        }
      };
  @TempDir Path directory;

  @BeforeEach
  void setUp() throws Exception {
    capture.start();
    logger.addAppender(capture);
    logger.setLevel(Level.ALL);
    when(source.commandName()).thenReturn("source");
    doAnswer(
            invocation -> {
              SourceEventAcceptor acceptor = invocation.getArgument(1);
              acceptor.accept(List.of(event(1)));
              acceptor.accept(List.of(event(2)));
              return null;
            })
        .when(source)
        .execute(anyString(), any());
  }

  @AfterEach
  void detach() {
    logger.removeAppender(capture);
    logger.setLevel(originalLevel);
    capture.stop();
  }

  private static RecordFleakData event(int value) {
    return (RecordFleakData) FleakData.wrap(Map.of("value", value));
  }

  private Path output() {
    return directory.resolve("output.jsonl");
  }

  private DagExecutor executor(String service, boolean enabled) {
    var definition =
        new AdjacencyListDagDefinition(
            JobContext.builder().otherProperties(Map.of("compiledDagEnabled", true)).build(),
            List.of(
                node("source", "source", null, "eval"),
                node("eval", "eval", "dict(v=$.value + 1)", "sink"),
                node("sink", "sink", null)),
            enabled);
    var job = new JobConfig("job", service, "test", definition);
    return DagExecutor.createDagExecutor(
        job,
        Map.of(
            "source", SigtermFlushTest.factory(CommandType.SOURCE, id -> source),
            "eval", new EvalCommandFactory(),
            "sink",
                SigtermFlushTest.factory(
                    CommandType.SINK, id -> new SigtermFlushTest.FileSink(id, output()))),
        new MetricClientProvider.NoopMetricClientProvider());
  }

  private void assertOneExecution() throws Exception {
    verify(source).initialize(any());
    verify(source).execute(eq("job"), any());
    verify(source).terminate();
    assertEquals(List.of("{\"v\":2}", "{\"v\":3}"), Files.readAllLines(output()));
  }

  private enum Sigma {
    ABSENT,
    DOWNSTREAM,
    SIBLING
  }

  @ParameterizedTest
  @EnumSource(Sigma.class)
  void gridWritesBothBatchesAndPreservesNestedSinkTags(Sigma sigma) throws Exception {
    var standard = runCleanup(false, sigma);
    var compiled = runCleanup(true, sigma);
    assertEquals(standard, compiled);
    assertEquals(
        List.of(2L, 3L), compiled.rows.stream().map(row -> row.unwrap().get("v")).toList());
    assertTrue(compiled.rows.stream().noneMatch(row -> row.getPayload().containsKey("drop")));
    assertTrue(
        compiled.calls.stream()
            .anyMatch(
                call ->
                    "out".equals(call.tags().get(METRIC_TAG_NODE_ID))
                        && call.tags().getOrDefault("object", "").contains("e=e")));
  }

  private record Delivery(List<RecordFleakData> rows, List<DagProgramTest.Call> calls) {}

  private Delivery runCleanup(boolean enabled, Sigma sigma) throws Exception {
    // Plus tests real rule matching. Here the command name alone should control the compiler,
    // even with a misleading Eval ID and literal and a last definition on another branch.
    var nodes = new ArrayList<DagNode>();
    var starts = sigma == Sigma.SIBLING ? List.of("sigmadetect", "sigma") : List.of("sigmadetect");
    nodes.add(new DagNode("source", "source", Map.of(), starts));
    nodes.add(
        node(
            "sigmadetect",
            "eval",
            "dict_remove_values(dict_merge($, dict(v=$.value+1, drop=null, label='sigmadetect',"
                + " '__tag__'=dict(object=arr_to_dict(array('e','a','Aa','BB'), k, k, k)))), null)",
            sigma == Sigma.DOWNSTREAM ? "sigma" : "out"));
    nodes.add(
        new DagNode(
            "out",
            "stdout",
            Map.of("encoding", Map.of("format", Map.of("type", "json", "mode", "object"))),
            List.of()));
    if (sigma == Sigma.DOWNSTREAM) nodes.add(node("sigma", "sigmadetect", null, "out"));
    if (sigma == Sigma.SIBLING) nodes.add(node("sigma", "sigmadetect", null));
    var job =
        new JobConfig(
            "job",
            "grid",
            "test",
            new AdjacencyListDagDefinition(JobContext.builder().build(), nodes, enabled));
    var calls = new ArrayList<DagProgramTest.Call>();
    var executor =
        DagExecutor.createDagExecutor(
            job,
            Map.of(
                "source",
                SigtermFlushTest.factory(CommandType.SOURCE, id -> source),
                "eval",
                new EvalCommandFactory(),
                "stdout",
                new StdOutSinkCommandFactory(),
                "sigmadetect",
                new NoopCommandFactory()),
            DagProgramTest.recordingMetrics(calls));
    var original = System.out;
    var bytes = new ByteArrayOutputStream();
    try (var probe = new GeneratedCodeProbe();
        var out = new PrintStream(bytes)) {
      System.setOut(out);
      executor.executeDag();
      probe.assertMode(enabled);
      assertEquals(enabled ? 2 : 0, probe.evaluations.get());
      assertEquals(enabled && sigma == Sigma.ABSENT, probe.emitsDirectMerge);
      assertEquals(enabled && sigma == Sigma.ABSENT, probe.emitsLiteralCleanup);
    } finally {
      System.setOut(original);
    }
    var rows = new ArrayList<RecordFleakData>();
    for (String line : bytes.toString().lines().filter(s -> s.startsWith("{")).toList()) {
      rows.add(OBJECT_MAPPER.readValue(line, RecordFleakData.class));
    }
    assertEquals(2, rows.size());
    return new Delivery(rows, calls);
  }

  @Test
  void compilesBeforeSourceInitializationAndReusesBothGeneratedMethods() throws Exception {
    try (var probe = new GeneratedCodeProbe()) {
      doAnswer(
              invocation -> {
                assertEquals(1, probe.compilations.get());
                assertEquals(0, probe.routes.get());
                return null;
              })
          .when(source)
          .initialize(any());
      var executor = executor("grid", true);
      String key = SECRET + "\"); throw new Error(); //";
      executor
          .jobConfig()
          .getDagDefinition()
          .getDag()
          .get(1)
          .setConfig(Map.of("expression", "dict(v=$.value + 1, 'extra'='" + key + "')"));
      executor.executeDag();
      probe.assertMode(true);
      assertEquals(4, probe.routes.get());
      assertEquals(2, probe.evaluations.get());
      var lines = Files.readAllLines(output());
      assertEquals(2, lines.size());
      assertTrue(lines.getFirst().contains(SECRET));
      assertEquals(
          1,
          messages.stream()
              .filter(m -> m.contains("mode=compiled specialized=1 ordinary=1"))
              .count());
      assertFalse(messages.toString().contains(SECRET));
    }
  }

  static Stream<Arguments> standardJobs() {
    return Stream.of(Arguments.of("grid", false), Arguments.of("embedded", true));
  }

  @ParameterizedTest
  @MethodSource("standardJobs")
  void standardExecutionNeverTouchesTheCompiler(String service, boolean enabled) throws Exception {
    try (var compiler = mockStatic(DagProgramCompiler.class)) {
      executor(service, enabled).executeDag();
      compiler.verifyNoInteractions();
      assertOneExecution();
    }
  }

  static Stream<Arguments> preparationFailures() {
    return Stream.of(
        Arguments.of(new UnsupportedOperationException(SECRET), "compiler_unavailable"),
        Arguments.of(new IllegalArgumentException(SECRET), "generation_rejected"),
        Arguments.of(new VerifyError(SECRET), "linkage_failure"),
        Arguments.of(new ReflectiveOperationException(SECRET), "binding_failure"),
        Arguments.of(new DagProgramCompiler.LimitExceeded(), "generation_limit"));
  }

  @ParameterizedTest
  @MethodSource("preparationFailures")
  void validJobFallsBackOnceWithASafeReason(Throwable failure, String reason) throws Exception {
    try (var compiler = mockStatic(InMemoryJavaCompiler.class)) {
      compiler.when(() -> InMemoryJavaCompiler.compile(anyString(), any())).thenThrow(failure);
      executor("grid", true).executeDag();
      compiler.verify(() -> InMemoryJavaCompiler.compile(anyString(), any()));
      assertOneExecution();
      assertEquals(
          1,
          messages.stream()
              .filter(m -> m.contains("mode=standard fallback=true reason=" + reason))
              .count());
      assertFalse(messages.toString().contains(SECRET));
    }
  }

  @Test
  void invalidGraphIsRejectedBeforeOptionalCompilation() throws Exception {
    var executor = executor("grid", true);
    executor.jobConfig().getDagDefinition().getDag().getFirst().setOutputs(List.of("missing"));
    try (var compiler = mockStatic(DagProgramCompiler.class)) {
      assertThrows(DagCompilationException.class, executor::executeDag);
      compiler.verifyNoInteractions();
      verify(source, never()).initialize(any());
      assertFalse(Files.exists(output()));
    }
  }

  @Test
  void boundedValidationDoesNotActivateCompilationEvenOnGrid() throws Exception {
    var executor = executor("grid", true);
    executor
        .jobConfig()
        .getDagDefinition()
        .getJobContext()
        .setOtherProperties(Map.of(JobContext.FLAG_BOUNDED_MODE, true));
    try (var compiler = mockStatic(DagProgramCompiler.class)) {
      executor.executeDag();
      compiler.verifyNoInteractions();
      assertOneExecution();
    }
  }

  @Test
  void invalidExpressionKeepsTheOriginalNodeFailureBeforeGeneration() throws Exception {
    var executor = executor("grid", true);
    executor
        .jobConfig()
        .getDagDefinition()
        .getDag()
        .get(1)
        .setConfig(Map.of("expression", "dict(broken="));
    try (var compiler = mockStatic(DagProgramCompiler.class)) {
      var error = assertThrows(DagCompilationException.class, executor::executeDag);
      assertEquals(DagCompilationException.ErrorType.NODE_COMPILATION, error.getErrorType());
      assertEquals("eval", error.getNodeId());
      compiler.verifyNoInteractions();
      verify(source, never()).initialize(any());
      assertFalse(messages.toString().contains("fallback"));
    }
  }

  @Test
  void initializationFailureDoesNotTriggerFallbackOrASecondAttempt() throws Exception {
    var failure = new IllegalStateException("source unavailable");
    doThrow(failure).when(source).initialize(any());
    try (var probe = new GeneratedCodeProbe()) {
      assertSame(
          failure, assertThrows(IllegalStateException.class, executor("grid", true)::executeDag));
      assertEquals(1, probe.compilations.get());
      assertEquals(0, probe.routes.get());
      verify(source).initialize(any());
      verify(source, never()).execute(anyString(), any());
      verify(source).terminate();
      assertFalse(messages.toString().contains("fallback"));
      assertFalse(Files.exists(output()));
    }
  }

  @Test
  void deepRoutesStayCompiledAndDeliverEachRecordOnce() throws Exception {
    var executor = executor("grid", true);
    var definition = executor.jobConfig().getDagDefinition();
    var nodes = new ArrayList<>(definition.getDag());
    String next = "eval";
    for (int i = 0; i < 300; i++) {
      String id = "step" + i;
      nodes.add(node(id, "eval", "$", next));
      next = id;
    }
    nodes.getFirst().setOutputs(List.of(next));
    definition.setDag(nodes);
    try (var probe = new GeneratedCodeProbe()) {
      executor.executeDag();
      probe.assertMode(true);
      // Each of the two batches visits every edge and evaluates each intermediate node.
      assertEquals(2 * (nodes.size() - 1), probe.routes.get());
      assertEquals(2 * (nodes.size() - 2), probe.evaluations.get());
      assertOneExecution();
    }
  }

  @Test
  void oversizedGraphUsesTheStandardRunnerWithoutCallingJavac() throws Exception {
    var executor = executor("grid", true);
    executor
        .jobConfig()
        .getDagDefinition()
        .getDag()
        .get(1)
        .setConfig(Map.of("expression", "dict(v=$.value + 1, absent=$" + ".key".repeat(100) + ")"));
    try (var compiler = mockStatic(InMemoryJavaCompiler.class)) {
      executor.executeDag();
      compiler.verifyNoInteractions();
      assertTrue(messages.toString().contains("fallback=true reason=generation_limit"));
      assertEquals(2, Files.readAllLines(output()).size());
    }
  }

  @Test
  void directlyHandledPatchAndExclusionsStillCountTowardTheGenerationLimit() throws Exception {
    // One cleanup, one merge, the base, the dictionary and 1,021 exclusions exceed 1,024.
    var executor = executor("grid", true);
    executor
        .jobConfig()
        .getDagDefinition()
        .getDag()
        .get(1)
        .setConfig(
            Map.of(
                "expression",
                "dict_remove_values(dict_merge($, dict())" + ", null".repeat(1021) + ")"));
    try (var compiler = mockStatic(InMemoryJavaCompiler.class)) {
      executor.executeDag();
      compiler.verifyNoInteractions();
      assertTrue(messages.toString().contains("fallback=true reason=generation_limit"));
      assertEquals(List.of("{\"value\":1}", "{\"value\":2}"), Files.readAllLines(output()));
    }
  }

  @Test
  void connectorFailureAfterAWriteDoesNotReplayTheInput() throws Exception {
    var failure = new IllegalStateException("source failed");
    doAnswer(
            invocation -> {
              SourceEventAcceptor acceptor = invocation.getArgument(1);
              acceptor.accept(List.of(event(1)));
              throw failure;
            })
        .when(source)
        .execute(anyString(), any());
    try (var probe = new GeneratedCodeProbe()) {
      assertSame(
          failure, assertThrows(IllegalStateException.class, executor("grid", true)::executeDag));
      probe.assertMode(true);
      verify(source).execute(anyString(), any());
      assertEquals(List.of("{\"v\":2}"), Files.readAllLines(output()));
      assertFalse(messages.toString().contains("fallback"));
    }
  }

  @Test
  void cancellationAndFatalFailuresNeverStartTheSource() {
    try (var compiler = mockStatic(InMemoryJavaCompiler.class)) {
      compiler
          .when(() -> InMemoryJavaCompiler.compile(anyString(), any()))
          .thenThrow(new CancellationException(), new OutOfMemoryError());
      assertThrows(CancellationException.class, executor("grid", true)::executeDag);
      assertThrows(OutOfMemoryError.class, executor("grid", true)::executeDag);
      verify(source, never()).initialize(any());
      assertFalse(messages.toString().contains("fallback"));
    }
  }

  @Test
  void rejectsBrokenJavaAndDoesNotExposeTheGeneratedText() {
    var failure =
        assertThrows(
            IllegalArgumentException.class,
            () -> InMemoryJavaCompiler.compile("invalid " + SECRET, new Object[0]));
    assertFalse(failure.toString().contains(SECRET));
  }
}
