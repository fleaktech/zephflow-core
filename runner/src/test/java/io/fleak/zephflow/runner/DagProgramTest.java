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
import static io.fleak.zephflow.lib.utils.MiscUtils.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.CommandType;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.execution.RunObserver;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.OperatorCommandRegistry;
import io.fleak.zephflow.lib.commands.s3.S3SinkCommand;
import io.fleak.zephflow.lib.commands.s3.S3SinkConfigValidator;
import io.fleak.zephflow.lib.commands.sink.AbstractBufferedFlusher;
import io.fleak.zephflow.lib.commands.sink.PassThroughMessagePreProcessor;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.SinkExecutionContext;
import io.fleak.zephflow.lib.serdes.encode.EncodingCompiler;
import io.fleak.zephflow.lib.serdes.encode.EncodingConfig;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition.DagNode;
import io.fleak.zephflow.runner.dag.Edge;
import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class DagProgramTest {
  private static final String SOURCE = "source with spaces";
  private static final String EVAL = "eval\"); throw new Error(); //";
  private static final Map<String, String> TAGS =
      Map.of(METRIC_TAG_SERVICE, "grid", METRIC_TAG_ENV, "test");

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void keepsEveryVisitInOrderIncludingEmptyBatchesAndRepeatedEdges(boolean debug) throws Exception {
    var nodes =
        List.of(
            node("end", "eval", "dict(v=$.v, label=$.label)"),
            node("empty", "filter", "false", "end"),
            node("identity", "noop", null, "end"),
            node("select", "filter", "$.v == 2", "end"),
            node(
                EVAL,
                "eval",
                "dict(v=$.v, label=case($.v == 2 => 'second', _ => 'first'))",
                "identity",
                "select",
                "empty",
                "identity"),
            node("check", "assertion", "$.v == 1"));
    var roots = List.of(EVAL, "check");
    var normal = run(nodes, roots, false, debug);
    var compiled = run(nodes, roots, true, debug);
    compare(normal, compiled);
    assertEquals(5, compiled.program.specialized());
    assertEquals(
        List.of(1L, 2L, 2L, 1L, 2L),
        compiled.result.getOutputEvents().get("end").stream()
            .map(event -> event.getPayload().get("v").unwrap())
            .toList());
    assertEquals(1, compiled.result.getOutputEvents().get("check").size());
    assertEquals("check", compiled.result.getFirstFailure().nodeId());
    assertEquals(
        "assertion '$.v == 1' failed",
        compiled.result.getErrorByStep().get("check").get(SOURCE).getFirst().errorMessage());
    assertSame(compiled.inputs.getLast(), compiled.result.identifiedFailures().getFirst().record());
    assertTrue(
        compiled.calls.stream()
            .anyMatch(call -> "override".equals(call.tags.get(METRIC_TAG_CALLING_USER))));
    if (debug) {
      var upstream = compiled.result.getOutputByStep().get("end");
      assertEquals(List.of("identity", "select", "empty"), new ArrayList<>(upstream.keySet()));
      assertTrue(upstream.get("empty").isEmpty());
      var snapshot = compiled.result.getOutputByStep().get(EVAL).get(SOURCE).getFirst();
      assertNotSame(snapshot, compiled.result.getOutputEvents().get("end").getFirst());
      compiled.result.getOutputEvents().get("end").getFirst().getPayload().clear();
      assertTrue(snapshot.getPayload().containsKey("v"));
    } else {
      assertTrue(compiled.result.getOutputByStep().isEmpty());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void observersFollowFanOutCopiesEmptyPathsAndErrorsWithoutChangingExecution(boolean compiled)
      throws Exception {
    var nodes =
        List.of(
            node("copy", "eval", "dict(v=$.v)", "kept", "removed", "failed"),
            node("kept", "noop", null),
            node("removed", "filter", "false"),
            node("failed", "assertion", "$.v == 1"));
    var roots = List.of("copy");
    var expected = run(nodes, roots, compiled, true);
    var calls = new ArrayList<Call>();
    var metrics = recordingMetrics(calls);
    var prepared = prepare(nodes, roots, compiled, metrics);
    var observer = mock(RunObserver.class);
    when(observer.enabled()).thenReturn(true);
    doThrow(new IllegalStateException())
        .when(observer)
        .scalarResult(eq("failed"), any(), any(), anyBoolean());
    prepared.runner.observeWith(observer);
    var inputs = List.of(event(1), event(2));
    try {
      var result =
          prepared.runner.run(inputs, "user", new NoSourceDagRunner.DagRunConfig(true, true));
      compare(expected, new Outcome(result, prepared.program, inputs, metrics.summarize(), calls));
      var copy = result.getOutputEvents().get("kept").getLast();
      verify(observer)
          .scalarResult(eq("copy"), same(inputs.getLast()), eq(List.of(copy)), eq(false));
      verify(observer).scalarResult(eq("removed"), same(copy), eq(List.of()), eq(false));
      verify(observer).scalarResult(eq("failed"), same(copy), eq(List.of()), eq(true));
      verify(observer, times(2)).gap();
    } finally {
      prepared.runner.terminate();
      prepared.runner.terminate();
    }
    verify(observer).finish();
  }

  @Test
  void compiledCompoundAssertionNamesTheFalseClause() throws Exception {
    var nodes = List.of(node("check", "assertion", "$.v != null and $.v == 1"));
    var roots = List.of("check");
    var normal = run(nodes, roots, false, false);
    var compiled = run(nodes, roots, true, false);
    compare(normal, compiled);
    assertEquals(1, compiled.program.specialized());
    assertEquals(
        "assertion '$.v != null and $.v == 1' failed: '$.v == 1' is false",
        compiled.result.getErrorByStep().get("check").get(SOURCE).getFirst().errorMessage());
  }

  @Test
  void preservesFieldOrderAndIndependentContainersThroughDictionaryConstruction() throws Exception {
    String literal = "dict(a=dict(b=dict(c=1)), 'a.b'=dict(c=2))";
    String cleanup =
        "dict_remove_values(dict_merge($, dict(copy=$.nested, x=null)), null, 0, 'skip')";
    var nodes =
        List.of(
            node("literal", "eval", literal),
            node("merge", "eval", "dict_merge(null, " + literal + ")"),
            node("clean", "eval", cleanup),
            node("intermediate", "eval", cleanup, "after"),
            node("after", "eval", "$"));
    var roots = List.of("literal", "merge", "clean", "intermediate");
    var normal = run(nodes, roots, false, true);
    var compiled = run(nodes, roots, true, true);
    assertEquals(5, compiled.program.specialized());
    for (String id : List.of("literal", "merge", "clean", "after")) {
      var expected = normal.result.getOutputEvents().get(id).getFirst();
      var actual = compiled.result.getOutputEvents().get(id).getFirst();
      assertEquals(
          new ArrayList<>(expected.getPayload().keySet()),
          new ArrayList<>(actual.getPayload().keySet()));
      assertArrayEquals(
          OBJECT_MAPPER.writeValueAsBytes(expected), OBJECT_MAPPER.writeValueAsBytes(actual));
    }
    compare(normal, compiled);
    var clean = compiled.result.getOutputEvents().get("after").getFirst().getPayload();
    assertNotSame(clean.get("copy"), clean.get("nested"));
    assertNotSame(clean.get("nested"), compiled.inputs.getFirst().getPayload().get("nested"));
    assertNotSame(
        clean.get("copy").getPayload().get("keep"), clean.get("nested").getPayload().get("keep"));
    assertEquals(List.of("0", 1L), clean.get("copy").getPayload().get("items").unwrap());
    assertFalse(clean.containsKey("x"));
    var input = compiled.inputs.getFirst();
    var leaf = compiled.result.getOutputEvents().get("clean").getFirst();
    var original = input.getPayload().get("nested");
    var changed = leaf.getPayload().get("nested");
    assertNotSame(input, leaf);
    assertNotSame(original, changed);
    assertNotSame(changed, leaf.getPayload().get("copy"));
    assertNotSame(original.getPayload().get("items"), changed.getPayload().get("items"));
    assertSame(original.getPayload().get("keep"), changed.getPayload().get("keep"));
    assertNotSame(changed.getPayload().get("keep"), clean.get("nested").getPayload().get("keep"));
    var snapshot = compiled.result.getOutputByStep().get("clean").get(SOURCE).getFirst();
    assertNotSame(
        changed.getPayload().get("keep"),
        snapshot.getPayload().get("nested").getPayload().get("keep"));
    changed.getPayload().clear();
    assertEquals(List.of(0L, "0", "skip", 1L), original.getPayload().get("items").unwrap());
    assertEquals(
        List.of("0", 1L), snapshot.getPayload().get("nested").getPayload().get("items").unwrap());
    assertEquals(clean.get("nested"), leaf.getPayload().get("copy"));
  }

  @Test
  void preservesTypedValuesNestedArraysAndObservableText() throws Exception {
    String merge = "dict_merge(dict(a=0, b=1), dict(e=2, a=3, 'Aa'=4, 'BB'=5, e=6))";
    String cleanup = "dict_remove_values(dict_merge(null, dict(n=$.nested)), null)";
    var nodes =
        List.of(
            node("text", "eval", "dict(s=to_str(" + merge + "), c=concat('='," + merge + "))"),
            node("nested", "eval", "dict(result=" + cleanup + ")"),
            node("dynamic", "eval", "dict_remove_values(dict_merge($, dict(v=$.v)), $.missing)"),
            node(
                "typed",
                "eval",
                "dict_remove_values(dict_merge(null, dict(s='0', n=0.0, near=0.0000001, b=false,"
                    + " l=9007199254740993, d=1.5, keep=null, empty=dict(x=0), middle=dict(a=1, b=0, c=2),"
                    + " items=array(1, array(0), dict(x=0), null, 3.5, 'skip'))), 0, 'skip', 9007199254740992)"),
            node("bad", "eval", "dict_merge(9, dict(x=dict_merge(42,dict()), x=1))"));
    var roots = nodes.stream().map(DagNode::getId).toList();
    var normal = run(nodes, roots, false, true);
    var compiled = run(nodes, roots, true, true);
    compare(normal, compiled);
    var outputs = compiled.result.getOutputEvents();
    var typed = outputs.get("typed").getFirst().unwrap();
    assertEquals(normal.result.getOutputEvents().get("typed").getFirst().unwrap(), typed);
    assertEquals(9007199254740993L, typed.get("l"));
    assertEquals(1.5, typed.get("d"));
    assertEquals("0", typed.get("s"));
    assertEquals(false, typed.get("b"));
    assertFalse(typed.containsKey("n"));
    assertFalse(typed.containsKey("near"));
    assertTrue(typed.containsKey("keep"));
    assertEquals(Map.of(), typed.get("empty"));
    assertEquals(Map.of("a", 1L, "c", 2L), typed.get("middle"));
    assertEquals(java.util.Arrays.asList(1L, List.of(), Map.of(), null, 3.5), typed.get("items"));
    var original = compiled.inputs.getFirst().getPayload().get("nested");
    assertNotSame(
        original,
        outputs.get("nested").getFirst().getPayload().get("result").getPayload().get("n"));
    assertNotSame(original, outputs.get("dynamic").getFirst().getPayload().get("nested"));
    var text = outputs.get("text").getFirst().unwrap();
    assertEquals("=" + text.get("s"), text.get("c"));
    assertEquals("bad", compiled.result.getFirstFailure().nodeId());
    assertTrue(compiled.result.getFirstFailure().errorMessage().contains("42"));
    assertSame(
        compiled.inputs.getFirst(), compiled.result.identifiedFailures().getFirst().record());
  }

  @Test
  void evaluatesTheBaseAndEachFieldOnceInSourceOrderEvenWithDuplicates() throws Exception {
    var nodes =
        List.of(
            node("merge", "eval", "dict_merge($.base, dict(v=$.first, v=$.last, original=$.v))"));
    var prepared =
        prepare(nodes, List.of("merge"), true, new MetricClientProvider.NoopMetricClientProvider());
    try {
      var fields = spy(new HashMap<String, FleakData>());
      fields.put("base", FleakData.wrap(Map.of("v", 8)));
      fields.put("first", FleakData.wrap(1));
      fields.put("last", FleakData.wrap(2));
      fields.put("v", FleakData.wrap(3));
      var input = new RecordFleakData();
      input.setPayload(fields);
      var output = prepared.program.targets().getFirst().expression().evaluate(input);
      assertEquals(Map.of("v", 2L, "original", 3L), output.unwrap());
      var order = inOrder(fields);
      order.verify(fields).get("base");
      order.verify(fields).get("first");
      order.verify(fields).get("last");
      order.verify(fields).get("v");
      verify(fields, times(4)).get(any());
    } finally {
      prepared.runner.terminate();
    }
  }

  @Test
  void checksEveryConsumerBeforeSharingARecord() throws Exception {
    var json = Map.of("format", Map.of("type", "json", "mode", "object"));
    var stdout = new DagNode("out", "stdout", Map.of("encoding", json), List.of());
    var kafka =
        new DagNode(
            "kafka",
            "kafkasink",
            Map.of("broker", "localhost:9092", "topic", "test", "encoding", json),
            List.of());
    var keyed = kafka.duplicate();
    keyed.setId("keyed");
    keyed.getConfig().put("partitionKeyFieldExpressionStr", "$.nested");
    var plugin = kafka.duplicate();
    plugin.setId("partitioner");
    plugin.getConfig().put("properties", Map.of("partitioner.class", "custom.Partitioner"));
    var custom = new DagNode("plugin", "customsink", Map.of("encoding", json), List.of());
    String cleanup = "dict_remove_values(dict_merge($, dict(copy=$.nested)), null)";
    var nodes =
        List.of(
            node("plain", "eval", cleanup, "out", "kafka"),
            node("mixed", "eval", cleanup, "out", "next"),
            node("unknown", "eval", cleanup, "plugin"),
            node("partitioned", "eval", cleanup, "keyed"),
            node("customKey", "eval", cleanup, "partitioner"),
            node("next", "eval", "$.nested"),
            stdout,
            kafka,
            custom,
            keyed,
            plugin);
    var commands = new HashMap<>(OperatorCommandRegistry.OPERATOR_COMMANDS);
    commands.put(
        "customsink",
        SigtermFlushTest.factory(CommandType.SINK, id -> mock(SimpleSinkCommand.class)));
    var dag =
        new DagCompiler(commands)
            .compile(
                new AdjacencyListDagDefinition(
                    JobContext.builder().metricTags(TAGS).build(), nodes),
                false);
    var program =
        DagProgramCompiler.compile(
            SOURCE,
            dag.getEntryNodes().stream().map(n -> new Edge(SOURCE, n.getId())).toList(),
            dag,
            nodes);
    // Evaluate the selected code without initializing the network connectors.
    var input = event(1);
    var child = input.getPayload().get("nested");
    for (String id : List.of("plain", "mixed", "unknown", "partitioned", "customKey")) {
      var result = program.targets().get(program.positions().get(id)).expression().evaluate(input);
      assertNotSame(input, result);
      assertNotSame(
          input.getPayload().get(EVENT_TAG_FIELD), result.getPayload().get(EVENT_TAG_FIELD));
      assertEquals(child.unwrap(), result.getPayload().get("copy").unwrap());
      if ("plain".equals(id)) {
        assertSame(child, result.getPayload().get("copy"));
      } else {
        assertNotSame(child, result.getPayload().get("copy"), id);
        assertNotSame(result.getPayload().get("nested"), result.getPayload().get("copy"), id);
      }
    }
  }

  static Stream<Map<String, Object>> fileEncodings() {
    var lines = Map.of("type", "json", "mode", "lines");
    return Stream.of(
        Map.of("format", lines, "compression", List.of()),
        Map.of("format", lines, "compression", "gzip"),
        Map.of("format", lines, "compression", List.of("gzip")),
        Map.of("format", Map.of("type", "csv")));
  }

  @ParameterizedTest
  @MethodSource("fileEncodings")
  void fileWritersPreserveColumnsTextAndCompressedSize(
      Map<String, Object> encoding, @TempDir Path directory) throws Exception {
    var lines = Map.of("type", "json", "mode", "lines");
    var config = OBJECT_MAPPER.convertValue(encoding, EncodingConfig.class);
    var writer = EncodingCompiler.fileWriter(config, S3SinkConfigValidator.CAPABILITY);
    boolean compressed = config.compression() != null && !config.compression().isEmpty();
    boolean plain = !compressed && lines.equals(encoding.get("format"));
    var files = new ArrayList<byte[]>();
    for (boolean compiled : List.of(false, true)) {
      var records = new ArrayList<RecordFleakData>();
      var flusher = bufferedFlusher();
      when(flusher.flush(any(), anyMap()))
          .thenAnswer(
              invocation -> {
                SimpleSinkCommand.PreparedInputEvents<RecordFleakData> batch =
                    invocation.getArgument(0);
                records.addAll(batch.preparedList());
                return new SimpleSinkCommand.FlushResult(records.size(), 0, List.of());
              });
      var cleanup =
          node(
              "clean",
              "eval",
              "dict_remove_values(dict_merge($, dict(ordered=arr_to_dict(array('e','a'), k, k, k))), null)",
              "plain",
              "file");
      var stdout =
          new DagNode("plain", "stdout", Map.of("encoding", Map.of("format", lines)), List.of());
      var runner = fileRunner(compiled, List.of(cleanup, stdout), encoding, flusher);
      var inputs = List.of(event(1), event(2));
      try {
        assertFalse(
            runner
                .run(inputs, "user", new NoSourceDagRunner.DagRunConfig(true, true))
                .hasFailure());
      } finally {
        runner.terminate();
      }
      assertEquals(2, records.size());
      var child = inputs.getFirst().getPayload().get("nested");
      assertEquals(plain && compiled, child == records.getFirst().getPayload().get("nested"));
      assertEquals(Map.of("a", "a", "e", "e"), records.getFirst().unwrap().get("ordered"));
      var written = writer.writeToTempFiles(records, directory);
      assertEquals(1, written.size());
      files.add(Files.readAllBytes(written.getFirst().toPath()));
    }
    assertEquals(files.getFirst().length, files.getLast().length);
    if (compressed) {
      assertArrayEquals(gunzip(files.getFirst()), gunzip(files.getLast()));
    } else if (plain) {
      var reader = OBJECT_MAPPER.readerFor(Object.class);
      assertEquals(
          reader.readValues(files.getFirst()).readAll(),
          reader.readValues(files.getLast()).readAll());
    } else {
      assertArrayEquals(files.getFirst(), files.getLast());
      assertTrue(new String(files.getFirst()).contains("a=a"));
    }
  }

  private static byte[] gunzip(byte[] bytes) throws Exception {
    try (var in = new GZIPInputStream(new ByteArrayInputStream(bytes))) {
      return in.readAllBytes();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void promotionBeforeABufferedSinkKeepsFailuresWithTheOriginalWrite(boolean compiled)
      throws Exception {
    var writes = new ArrayList<RecordFleakData>();
    var flusher = bufferedFlusher();
    when(flusher.flush(any(), anyMap()))
        .thenAnswer(
            invocation -> {
              SimpleSinkCommand.PreparedInputEvents<RecordFleakData> batch =
                  invocation.getArgument(0);
              writes.add(batch.preparedList().getFirst());
              return new SimpleSinkCommand.FlushResult(
                  1,
                  0,
                  writes.size() == 1
                      ? List.of()
                      : List.of(new ErrorOutput(writes.getFirst(), "earlier")));
            });
    var nodes =
        List.of(
            node("clean", "eval", "dict_remove_values(dict_merge($, dict()), null)", "promote"),
            node("promote", "eval", "$.nested", "file"));
    var runner =
        fileRunner(
            compiled, nodes, Map.of("format", Map.of("type", "json", "mode", "lines")), flusher);
    var input = event(1);
    try {
      for (int i = 0; i < 2; i++) {
        assertFalse(
            runner
                .run(List.of(input), "user", new NoSourceDagRunner.DagRunConfig(true, true))
                .hasFailure());
      }
      assertEquals(2, writes.size());
      assertEquals(writes.getFirst(), writes.getLast());
      assertNotSame(writes.getFirst(), writes.getLast());
      assertNotSame(input.getPayload().get("nested"), writes.getFirst());
    } finally {
      runner.terminate();
    }
  }

  @SuppressWarnings("unchecked")
  private static AbstractBufferedFlusher<RecordFleakData> bufferedFlusher() {
    return mock(AbstractBufferedFlusher.class);
  }

  // Keep the validated S3 command and its real write/failure classification. Replace network
  // initialization with a controlled flusher so these tests never need an AWS client.
  private static NoSourceDagRunner fileRunner(
      boolean compiled,
      List<DagNode> upstream,
      Map<String, Object> encoding,
      AbstractBufferedFlusher<RecordFleakData> flusher)
      throws Exception {
    var nodes = new ArrayList<>(upstream);
    nodes.add(
        new DagNode(
            "file",
            "s3sink",
            Map.of(
                "regionStr",
                "us-east-1",
                "bucketName",
                "test",
                "keyName",
                "events",
                "encoding",
                encoding),
            List.of()));
    var definition =
        new AdjacencyListDagDefinition(JobContext.builder().metricTags(TAGS).build(), nodes);
    var dag = new DagCompiler(OperatorCommandRegistry.OPERATOR_COMMANDS).compile(definition, false);
    var edges = List.of(new Edge(SOURCE, "clean"));
    var program = compiled ? DagProgramCompiler.compile(SOURCE, edges, dag, nodes) : null;
    var metrics = new MetricClientProvider.NoopMetricClientProvider();
    var counter = metrics.counter("test", TAGS);
    var sink = spy((S3SinkCommand) dag.lookupNode("file").getNodeContent());
    doNothing().when(sink).initialize(any());
    doReturn(
            new SinkExecutionContext<>(
                flusher,
                new PassThroughMessagePreProcessor(),
                counter,
                counter,
                counter,
                counter,
                counter))
        .when(sink)
        .getExecutionContext();
    dag.lookupNode("file").setNodeContent(sink);
    return new NoSourceDagRunner(
        program, edges, dag, metrics, DagRunCounters.createPipelineCounters(metrics, TAGS), true);
  }

  @Test
  void matchesShortCircuitingOperatorsLazyCallsInvalidArgumentsArraysAndErrorText()
      throws Exception {
    var nodes =
        List.of(
            node(
                "operations",
                "eval",
                "dict(x=-$.v + 3, x=2.5, 'quoted.key'='a;b', absent=$.missing.field,"
                    + " short=true or dict_merge(1,dict()), other=false and dict_merge(1,dict()),"
                    + " value=case(not false => $.v, _ => dict_merge(1,dict())),"
                    + " first=$.nested.items[0], lazy=arr_foreach(array(1, 2), item, item + $.v))"),
            node("arity", "eval", "dict(x=dict_remove_values(dict_merge(3, dict())))"),
            node("wrong", "eval", "dict_merge(9, dict(v=$.v))"),
            node("explode", "eval", "array(dict(a=$.v), 1, dict(b=$.v))"),
            node("filter", "filter", "dict_merge(9, dict(v=$.v))"),
            node("assert", "assertion", "dict_merge(9, dict(v=$.v))"));
    var roots = nodes.stream().map(DagNode::getId).toList();
    var normal = run(nodes, roots, false, true);
    var compiled = run(nodes, roots, true, true);
    compare(normal, compiled);
    assertEquals(6, compiled.program.specialized());
    assertEquals(2, compiled.result.getOutputEvents().get("operations").size());
    assertEquals(4, compiled.result.getOutputEvents().get("explode").size());
    assertEquals(5, compiled.result.getErrorByStep().size());
    assertTrue(
        compiled
            .result
            .getErrorByStep()
            .get("arity")
            .get(SOURCE)
            .getFirst()
            .errorMessage()
            .contains("dict_remove_values expects"));
    var expression = compiled.program.targets().get(1).expression();
    assertTrue(
        expression
            .evaluate(compiled.inputs.getFirst(), true)
            .getPayload()
            .get("x")
            .getStringValue()
            .contains("Failed to evaluate expression"));
  }

  @Test
  void leavesNestedPythonCallsWithTheCommandButCompilesSimilarTextAsData() throws Exception {
    var nodes =
        List.of(
            node("python", "eval", "dict(v=python('def convert(x): return x', $.v))"),
            node("literal", "eval", "dict(v='python()')"));
    var roots = List.of("python", "literal");
    var normal = run(nodes, roots, false, true);
    var compiled = run(nodes, roots, true, true);
    compare(normal, compiled);
    assertEquals(1, compiled.program.specialized());
    assertNull(compiled.program.targets().getFirst().expression());
    assertNotNull(compiled.program.targets().getLast().expression());
    assertEquals(
        List.of(1L, 2L),
        compiled.result.getOutputEvents().get("python").stream()
            .map(row -> row.getPayload().get("v").unwrap())
            .toList());
  }

  @Test
  void compiledNotMatchedFilterKeepsWhatNoSiblingFilterKeeps() throws Exception {
    var nodes =
        List.of(
            node("split", "noop", null, "rest", "one"),
            new DagNode("rest", "filter", Map.of("notMatched", true), List.of("endRest")),
            node("one", "filter", "$.v == 1", "endOne"),
            node("endRest", "eval", "dict(v=$.v + 10)"),
            node("endOne", "eval", "dict(v=$.v)"));
    var roots = List.of("split");
    var normal = run(nodes, roots, false, false);
    var compiled = run(nodes, roots, true, false);
    compare(normal, compiled);
    assertEquals(3, compiled.program.specialized());
    assertEquals(
        List.of(1L),
        compiled.result.getOutputEvents().get("endOne").stream()
            .map(event -> event.getPayload().get("v").unwrap())
            .toList());
    assertEquals(
        List.of(12L),
        compiled.result.getOutputEvents().get("endRest").stream()
            .map(event -> event.getPayload().get("v").unwrap())
            .toList());
  }

  @Test
  void programsAreTaskLocalAndReusableByConcurrentBatches() throws Exception {
    var nodes = List.of(node(EVAL, "eval", "dict(v=$.v + 1)"));
    var first =
        prepare(nodes, List.of(EVAL), true, new MetricClientProvider.NoopMetricClientProvider());
    var second =
        prepare(
            List.of(node(EVAL, "eval", "dict(v=$.v + 9)")),
            List.of(EVAL),
            true,
            new MetricClientProvider.NoopMetricClientProvider());
    assertConcurrentBatches(first, second, false);
  }

  @Test
  void sigmaGuardIsLocalToEachConcurrentProgram() throws Exception {
    var nodes =
        List.of(node(EVAL, "eval", "dict_remove_values(dict_merge($, dict(v=$.v + 1)), null)"));
    var first =
        prepare(nodes, List.of(EVAL), true, new MetricClientProvider.NoopMetricClientProvider());
    var second =
        prepare(
            List.of(
                node(EVAL, "eval", "dict_remove_values(dict_merge($, dict(v=$.v + 9)), null)"),
                node("other", "sigmadetect", null)),
            List.of(EVAL, "other"),
            true,
            new MetricClientProvider.NoopMetricClientProvider());
    assertConcurrentBatches(first, second, true);
  }

  private static void assertConcurrentBatches(Prepared first, Prepared second, boolean checkReuse)
      throws Exception {
    try (var pool = Executors.newFixedThreadPool(4)) {
      assertNotSame(first.program.code().getClass(), second.program.code().getClass());
      var results = new ArrayList<Future<DagResult>>();
      var inputs = new ArrayList<RecordFleakData>();
      for (int i = 0; i < 32; i++) {
        var input = event(i);
        inputs.add(input);
        var runner = i % 2 == 0 ? first.runner : second.runner;
        results.add(
            pool.submit(
                () ->
                    runner.run(
                        List.of(input), "user", new NoSourceDagRunner.DagRunConfig(true, true))));
      }
      for (int i = 0; i < results.size(); i++) {
        var output = results.get(i).get().getOutputEvents().get(EVAL).getFirst();
        assertEquals(i + (i % 2 == 0 ? 1 : 9), output.getPayload().get("v").getNumberValue());
        if (checkReuse) {
          assertEquals(
              i % 2 == 0,
              inputs.get(i).getPayload().get("nested") == output.getPayload().get("nested"));
        }
      }
    } finally {
      first.runner.terminate();
      second.runner.terminate();
    }
  }

  static DagNode node(String id, String command, String expression, String... outputs) {
    return new DagNode(
        id,
        command,
        expression == null ? Map.of() : Map.of("expression", expression),
        List.of(outputs));
  }

  private static RecordFleakData event(long value) {
    return (RecordFleakData)
        FleakData.wrap(
            Map.of(
                "v",
                value,
                EVENT_TAG_FIELD,
                Map.of(METRIC_TAG_CALLING_USER, "override"),
                "nested",
                Map.of("items", List.of(0L, "0", "skip", 1L), "keep", List.of("ok"))));
  }

  private record Prepared(NoSourceDagRunner runner, DagProgram program) {}

  record Call(String name, long value, Map<String, String> tags) {}

  private record Outcome(
      DagResult result,
      DagProgram program,
      List<RecordFleakData> inputs,
      RunSummary summary,
      List<Call> calls) {}

  private static Prepared prepare(
      List<DagNode> nodes, List<String> roots, boolean compiled, MetricClientProvider metrics)
      throws Exception {
    var definition =
        new AdjacencyListDagDefinition(JobContext.builder().metricTags(TAGS).build(), nodes);
    var commands = new HashMap<>(OperatorCommandRegistry.OPERATOR_COMMANDS);
    commands.put("sigmadetect", commands.get("noop"));
    var dag = new DagCompiler(commands).compile(definition, false);
    var edges = roots.stream().map(id -> new Edge(SOURCE, id)).toList();
    var program = compiled ? DagProgramCompiler.compile(SOURCE, edges, dag, nodes) : null;
    if (compiled) assertTrue(program.code().getClass().isHidden());
    return new Prepared(
        new NoSourceDagRunner(
            program,
            edges,
            dag,
            metrics,
            DagRunCounters.createPipelineCounters(metrics, TAGS),
            false),
        program);
  }

  static RunSummaryMetricClientProvider recordingMetrics(List<Call> calls) {
    return new RunSummaryMetricClientProvider(
        new MetricClientProvider.NoopMetricClientProvider() {
          @Override
          public FleakCounter counter(String name, Map<String, String> base) {
            return new FleakCounter() {
              @Override
              public void increase(Map<String, String> tags) {
                increase(1, tags);
              }

              @Override
              public void increase(long count, Map<String, String> tags) {
                var combined = new java.util.HashMap<>(base);
                combined.putAll(tags);
                calls.add(new Call(name, count, combined));
              }
            };
          }
        });
  }

  private static Outcome run(
      List<DagNode> nodes, List<String> roots, boolean compiled, boolean debug) throws Exception {
    var calls = new ArrayList<Call>();
    var metrics = recordingMetrics(calls);
    var prepared = prepare(nodes, roots, compiled, metrics);
    var inputs = List.of(event(1), event(2));
    try {
      var result =
          prepared.runner.run(inputs, "user", new NoSourceDagRunner.DagRunConfig(true, debug));
      return new Outcome(result, prepared.program, inputs, metrics.summarize(), calls);
    } finally {
      prepared.runner.terminate();
    }
  }

  private static void compare(Outcome expected, Outcome actual) throws Exception {
    assertEquals(expected.inputs, actual.inputs);
    assertEquals(expected.result.getOutputByStep(), actual.result.getOutputByStep());
    assertEquals(expected.result.getOutputEvents(), actual.result.getOutputEvents());
    assertArrayEquals(
        OBJECT_MAPPER.writeValueAsBytes(expected.result),
        OBJECT_MAPPER.writeValueAsBytes(actual.result));
    assertEquals(expected.result.getErrorByStep(), actual.result.getErrorByStep());
    assertEquals(expected.result.getFirstFailure(), actual.result.getFirstFailure());
    assertEquals(expected.result.getFailedRecordsByNode(), actual.result.getFailedRecordsByNode());
    assertEquals(expected.summary, actual.summary);
    assertEquals(expected.calls, actual.calls);
  }
}
