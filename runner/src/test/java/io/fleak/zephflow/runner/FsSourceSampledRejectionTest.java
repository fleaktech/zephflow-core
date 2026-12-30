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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockStatic;

import com.sun.net.httpserver.HttpServer;
import io.fleak.zephflow.api.CommandFactory;
import io.fleak.zephflow.api.CommandType;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.commands.fssource.FsSourceCommand;
import io.fleak.zephflow.lib.commands.fssource.api.FsBackendRegistry;
import io.fleak.zephflow.lib.commands.fssource.backend.local.LocalFsBackend;
import io.fleak.zephflow.lib.commands.sample.SampleCommand;
import io.fleak.zephflow.lib.deadletter.DeadLetter;
import io.fleak.zephflow.lib.dlq.DeadLetterNotStoredException;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.dlq.DlqWriterFactory;
import io.fleak.zephflow.lib.utils.JsonUtils;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The file source dead-letters the record a sink rejected after a Sample node held it, and marks
 * its file as read only then.
 */
class FsSourceSampledRejectionTest {

  private static final String REJECTED = "too-large";
  private static final Map<String, Object> HOLDS_REJECTED = sample("$.host == 'too-large'", 3);
  private static final Map<String, Object> RENAMES =
      Map.of("expression", "dict(host=$.host, note='made by a node')");
  private static final int BUFFERS = 1000;
  private static final int SENDS_AT_ONCE = 1;

  @TempDir Path root;
  private HttpServer checkpoints;
  private final List<String> events = new CopyOnWriteArrayList<>();
  private final List<DeadLetter> deadLetters = new CopyOnWriteArrayList<>();
  private boolean storeIsDown;
  private BufferingTestSink sink;
  private FsSourceCommand source;

  @BeforeEach
  void setUp() throws Exception {
    // Loading the commands registers the backend too, once per JVM
    DagExecutor.loadCommands();
    FsBackendRegistry.unregister("file");
    FsBackendRegistry.register(new LocalFsBackend());
    checkpoints = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    checkpoints.createContext(
        "/",
        exchange -> {
          String body =
              new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
          Matcher file = Pattern.compile("f_\\d\\.jsonl").matcher(body);
          while (file.find()) {
            if (!events.contains("read " + file.group())) {
              events.add("read " + file.group());
            }
          }
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });
    checkpoints.start();
  }

  @AfterEach
  void tearDown() {
    checkpoints.stop(0);
    FsBackendRegistry.unregister("file");
  }

  @ParameterizedTest
  @CsvSource({
    "1,none",
    "1,before",
    "1,after",
    "1,both",
    "1000,none",
    "1000,before",
    "1000,after",
    "1000,both"
  })
  void theHeldRecordIsDeadLetteredAndNoOther(int batchSize, String eval) throws Exception {
    file(1, REJECTED, "b");
    file(2, "c", "d");
    file(3, "e", REJECTED);
    file(4, REJECTED, "f");
    sink = new BufferingTestSink(batchSize, REJECTED);
    List<Object> nodes = new ArrayList<>(List.of(HOLDS_REJECTED));
    if (eval.equals("before") || eval.equals("both")) nodes.addFirst(RENAMES);
    if (eval.equals("after") || eval.equals("both")) nodes.addLast(RENAMES);

    run(nodes);

    assertDeadLetters("1/" + REJECTED);
    assertEquals(1, sink.sent.stream().flatMap(List::stream).filter(REJECTED::equals).count());
    assertReadAfterTheDeadLetter("f_1.jsonl");
    assertRead(1, 2, 3, 4);
  }

  @ParameterizedTest
  @ValueSource(ints = {SENDS_AT_ONCE, BUFFERS})
  void aRecordReleasedAtTheEndOfTheRunIsDeadLettered(int batchSize) throws Exception {
    file(1, REJECTED, "b");
    file(2, "c");
    sink = new BufferingTestSink(batchSize, REJECTED);

    run(List.of(HOLDS_REJECTED));

    assertDeadLetters("1/" + REJECTED);
    assertReadAfterTheDeadLetter("f_1.jsonl");
    assertRead(1, 2);
  }

  @Test
  void aFileIsReadOnceItsHeldRecordIsReleasedAndNotAtTheEndOfTheRun() throws Exception {
    file(1, REJECTED);
    file(2, REJECTED, REJECTED);
    file(3, "last");
    sink = new BufferingTestSink(SENDS_AT_ONCE);
    beforeSending("last", () -> events.add("last file"));

    run(List.of(HOLDS_REJECTED));

    assertEquals(
        List.of("read f_1.jsonl", "read f_2.jsonl", "last file", "read f_3.jsonl"), events);
  }

  @Test
  void aFileWithAHeldRecordIsNotReadBeforeItIsReleased() throws Exception {
    file(1, REJECTED);
    file(2, "last");
    sink = new BufferingTestSink(SENDS_AT_ONCE);
    beforeSending("last", () -> events.add("last file"));

    run(List.of(HOLDS_REJECTED));

    assertEquals("last file", events.getFirst());
    assertRead(1, 2);
  }

  @ParameterizedTest
  @ValueSource(ints = {SENDS_AT_ONCE, BUFFERS})
  void noFileIsReadBeforeItsRejectedRecordIsStored(int batchSize) throws Exception {
    storeIsDown = true;
    file(1, REJECTED);
    file(2, REJECTED, REJECTED);
    file(3, "c");
    sink = new BufferingTestSink(batchSize, REJECTED);

    assertThrows(DeadLetterNotStoredException.class, () -> run(List.of(HOLDS_REJECTED)));

    assertEquals(List.of(), events);
  }

  @Test
  void aFileThatIsReadAgainHasNoneOfItsRecordsDeadLettered() throws Exception {
    file(1, REJECTED);
    file(2, REJECTED, REJECTED, "bad");
    file(3, REJECTED);
    sink = new BufferingTestSink(SENDS_AT_ONCE, REJECTED, "bad");

    run(List.of(HOLDS_REJECTED));

    assertDeadLetters("1/" + REJECTED, "3/" + REJECTED);
    assertRead(1, 3);
  }

  @Test
  void aStoppedSourceStoresTheHeldRecordAndMarksItsFile() throws Exception {
    file(1, REJECTED, "stop");
    file(2, "never read");
    sink = new BufferingTestSink(SENDS_AT_ONCE, REJECTED);
    beforeSending("stop", () -> source.requestStop());

    run(List.of(HOLDS_REJECTED));

    assertDeadLetters("1/" + REJECTED);
    assertRead(1);
  }

  @Test
  void aPauseLeavesTheFileWithAHeldRecordUnread() throws Exception {
    file(1, REJECTED);
    file(2, "pause");
    file(3, "c");
    sink = new BufferingTestSink(SENDS_AT_ONCE, REJECTED);
    List<String> whilePaused = new CopyOnWriteArrayList<>();
    beforeSending(
        "pause",
        () -> {
          source.requestPause();
          Thread.ofPlatform()
              .daemon()
              .start(
                  () -> {
                    while (!source.isPaused()) {
                      Thread.onSpinWait();
                    }
                    whilePaused.add("paused");
                    whilePaused.addAll(events);
                    source.requestResume();
                  });
        });

    run(List.of(HOLDS_REJECTED));

    assertEquals(List.of("paused"), whilePaused);
    assertDeadLetters("1/" + REJECTED);
    assertRead(1, 2, 3);
  }

  /** As before: the source reads a file again when a sink rejects one of its records at once. */
  @Test
  void withoutASampleARejectionWhileWritingHoldsTheFile() throws Exception {
    file(1, REJECTED, "b");
    file(2, "c");
    sink = new BufferingTestSink(SENDS_AT_ONCE, REJECTED);

    run(List.of());

    assertDeadLetters();
    assertRead(2);
  }

  @Test
  void withoutASampleALaterRejectionIsOnlyLogged() throws Exception {
    file(1, REJECTED, "b");
    file(2, "c");
    sink = new BufferingTestSink(BUFFERS, REJECTED);

    run(List.of());

    assertDeadLetters();
    assertRead(1, 2);
  }

  private void file(int number, String... hosts) throws Exception {
    StringBuilder lines = new StringBuilder();
    for (String host : hosts) {
      lines.append("{\"file\":%d,\"host\":\"%s\"}\n".formatted(number, host));
    }
    Files.writeString(root.resolve("f_" + number + ".jsonl"), lines);
  }

  private static Map<String, Object> sample(String condition, int rate) {
    return Map.of("rules", List.of(Map.of("condition", condition, "sampleRate", rate)));
  }

  private void beforeSending(String host, Runnable action) {
    sink.beforeSending =
        hosts -> {
          if (hosts.contains(host)) action.run();
        };
  }

  private void assertDeadLetters(String... expected) {
    assertEquals(
        List.of(expected),
        deadLetters.stream()
            .map(letter -> StandardCharsets.UTF_8.decode(letter.getValue().duplicate()).toString())
            .map(json -> JsonUtils.fromJsonString(json, Map.class))
            .map(record -> record.get("file") + "/" + record.get("host"))
            .toList());
    deadLetters.forEach(
        letter -> {
          assertEquals("sink", letter.getNodeId().toString());
          assertTrue(letter.getErrorMessage().toString().contains("too large"));
        });
  }

  private void assertReadAfterTheDeadLetter(String file) {
    assertTrue(events.indexOf("dead letter") < events.indexOf("read " + file), events::toString);
  }

  private void assertRead(Integer... files) {
    assertEquals(
        Stream.of(files).map(number -> "read f_" + number + ".jsonl").toList(),
        events.stream().filter(event -> event.startsWith("read")).sorted().toList());
  }

  /** Runs the source, the nodes in a row and the sink to the end. A list of rules is a Sample. */
  private void run(List<?> nodes) throws Exception {
    List<AdjacencyListDagDefinition.DagNode> dag = new ArrayList<>();
    for (int index = nodes.size() - 1; index >= 0; index--) {
      Map<?, ?> config = (Map<?, ?>) nodes.get(index);
      boolean samples = config.containsKey("rules");
      dag.addFirst(
          node(
              "node-" + index,
              samples ? "sample" : "eval",
              config,
              index == nodes.size() - 1 ? "sink" : "node-" + (index + 1)));
    }
    dag.addFirst(
        node(
            "source",
            "fssource",
            Map.of(
                "backend",
                "file",
                "root",
                root.toUri().toString(),
                "fileNameRegex",
                "f_(?<ts>\\d+)\\.jsonl",
                "decoding",
                Map.of(
                    "compression",
                    List.of("auto"),
                    "format",
                    Map.of("type", "json", "mode", "lines"))),
            nodes.isEmpty() ? "sink" : "node-0"));
    dag.addLast(node("sink", "testsink", Map.of(), null));
    JobContext context =
        JobContext.builder()
            .otherProperties(
                new HashMap<>(
                    Map.of(
                        JobContext.CHECKPOINT_URL,
                        "http://127.0.0.1:" + checkpoints.getAddress().getPort(),
                        JobContext.FLAG_SKIP_RAW_DATA_SAMPLING,
                        true)))
            .dlqConfig(JobContext.S3DlqConfig.builder().region("r").bucket("b").build())
            .build();
    JobConfig job =
        JobConfig.builder()
            .dagDefinition(
                AdjacencyListDagDefinition.builder().jobContext(context).dag(dag).build())
            .jobId("job")
            .environment("env")
            .service("service")
            .build();
    try (var writers = mockStatic(DlqWriterFactory.class)) {
      writers
          .when(() -> DlqWriterFactory.createDlqWriter(any(), any(), any(), any()))
          .thenReturn(new RecordingDlqWriter());
      DagExecutor.createDagExecutor(
              job, factories(), new MetricClientProvider.NoopMetricClientProvider())
          .executeDag();
    }
    assertFalse(sink.closedWhileSending.get());
  }

  private static AdjacencyListDagDefinition.DagNode node(
      String id, String command, Map<?, ?> config, String output) {
    Map<String, Object> typed = new HashMap<>();
    config.forEach((key, value) -> typed.put((String) key, value));
    return AdjacencyListDagDefinition.DagNode.builder()
        .id(id)
        .commandName(command)
        .config(typed)
        .outputs(output == null ? List.of() : List.of(output))
        .build();
  }

  private Map<String, CommandFactory> factories() {
    Map<String, CommandFactory> factories = new HashMap<>(DagExecutor.loadCommands());
    factories.put("testsink", wrap(CommandType.SINK, (id, context) -> sink));
    CommandFactory samples = factories.get("sample");
    factories.put(
        "sample",
        wrap(
            samples.commandType(),
            (id, context) -> {
              SampleCommand sample = (SampleCommand) samples.createCommand(id, context);
              sample.setRandom(
                  new Random() {
                    @Override
                    public int nextInt(int bound) {
                      return bound - 1;
                    }
                  });
              return sample;
            }));
    CommandFactory sources = factories.get("fssource");
    factories.put(
        "fssource",
        wrap(
            sources.commandType(),
            (id, context) -> {
              source = (FsSourceCommand) sources.createCommand(id, context);
              return source;
            }));
    return factories;
  }

  private interface Creator {
    OperatorCommand create(String nodeId, JobContext jobContext);
  }

  private static CommandFactory wrap(CommandType type, Creator creator) {
    return new CommandFactory() {
      @Override
      public OperatorCommand createCommand(String nodeId, JobContext jobContext) {
        return creator.create(nodeId, jobContext);
      }

      @Override
      public CommandType commandType() {
        return type;
      }
    };
  }

  private final class RecordingDlqWriter extends DlqWriter {
    @Override
    protected void doWrite(DeadLetter deadLetter) {
      if (storeIsDown) {
        throw new DeadLetterNotStoredException("storage down", null);
      }
      deadLetters.add(deadLetter);
      events.add("dead letter");
    }

    @Override
    public void open() {}

    @Override
    public void close() {}
  }
}
