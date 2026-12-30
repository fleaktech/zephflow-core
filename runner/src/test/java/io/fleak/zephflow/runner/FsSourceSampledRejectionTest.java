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
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;

import com.sun.net.httpserver.HttpServer;
import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.api.CommandFactory;
import io.fleak.zephflow.api.CommandType;
import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.ScalarCommand;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.fssource.FsSourceCommand;
import io.fleak.zephflow.lib.commands.fssource.api.FsBackendRegistry;
import io.fleak.zephflow.lib.commands.fssource.backend.local.LocalFsBackend;
import io.fleak.zephflow.lib.commands.fssource.util.Partitioner;
import io.fleak.zephflow.lib.commands.noop.NoopConfigParser;
import io.fleak.zephflow.lib.commands.noop.NoopConfigValidator;
import io.fleak.zephflow.lib.commands.sample.SampleCommand;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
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
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The file source dead-letters the record a sink rejected after a Sample node held it, and marks
 * its file as read only then.
 */
@Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class FsSourceSampledRejectionTest {

  private static final String REJECTED = "too-large";
  private static final Map<String, Object> HOLDS_REJECTED = sample("$.host == 'too-large'", 3);
  private static final Map<String, Object> RENAMES =
      Map.of("expression", "dict(host=$.host, note='made by a node')");
  private static final Map<String, Object> WRAPS = Map.of("expression", "dict(x=$)");
  private static final Map<String, Object> UNWRAPS = Map.of("expression", "$.x");
  private static final int BUFFERS = 1000;
  private static final int SENDS_AT_ONCE = 1;

  @TempDir Path temp;
  private Path root;
  private HttpServer checkpoints;
  private final List<String> events = new CopyOnWriteArrayList<>();
  private final List<DeadLetter> deadLetters = new CopyOnWriteArrayList<>();
  private final Map<String, String> saves = new ConcurrentHashMap<>();
  private int storeFailures;
  private NoSourceDagRunner runner;
  private BufferingTestSink sink;
  private FsSourceCommand source;

  @BeforeEach
  void setUp() throws Exception {
    // Files that share a checkpoint are not all named in it, so the first ones each have their own
    int attempt = 0;
    do {
      root = Files.createDirectory(temp.resolve("in" + attempt++));
    } while (IntStream.range(1, 5).map(this::checkpointOf).distinct().count() < 4);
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
          String bucket = exchange.getRequestURI().getPath();
          if (exchange.getRequestMethod().equals("GET")) {
            if (!saves.containsKey(bucket)) {
              // Without a body: a second write can take 40 ms on Linux, for each of 64 checkpoints
              exchange.sendResponseHeaders(200, -1);
              exchange.close();
              return;
            }
            byte[] saved = saves.get(bucket).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, saved.length);
            exchange.getResponseBody().write(saved);
            exchange.close();
            return;
          }
          saves.put(bucket, body);
          Matcher file = Pattern.compile("f_\\d+\\.jsonl").matcher(body);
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

  static Stream<List<Object>> nodesThatReturnTheSourcesOwnRecord() {
    return Stream.of(
        List.of(WRAPS, UNWRAPS, HOLDS_REJECTED),
        List.of(HOLDS_REJECTED, WRAPS, UNWRAPS),
        List.of(WRAPS, sample("$.x.host == 'too-large'", 3), UNWRAPS));
  }

  @ParameterizedTest
  @MethodSource("nodesThatReturnTheSourcesOwnRecord")
  void aRecordThatEvalsWrapAndUnwrapIsTraced(List<Object> nodes) throws Exception {
    file(1, REJECTED, "b");
    file(2, REJECTED, REJECTED);
    sink = new BufferingTestSink(BUFFERS, REJECTED);

    run(nodes);

    assertDeadLetters("1/" + REJECTED);
    assertRead(1, 2);
  }

  @ParameterizedTest
  @ValueSource(ints = {SENDS_AT_ONCE, BUFFERS})
  void aRecordReleasedByItsOwnBatchIsDeadLettered(int batchSize) throws Exception {
    file(1, REJECTED, REJECTED, REJECTED, "b");
    file(2, "c");
    sink = new BufferingTestSink(batchSize, REJECTED);

    run(List.of(RENAMES, HOLDS_REJECTED, RENAMES));

    assertDeadLetters("1/" + REJECTED);
    assertReadAfterTheDeadLetter("f_1.jsonl");
    assertRead(1, 2);
  }

  @Test
  void aRecordReleasedByItsOwnBatchThatANodeFailsOnIsDeadLettered() throws Exception {
    file(1, "b", REJECTED, REJECTED, REJECTED);
    sink = new BufferingTestSink(SENDS_AT_ONCE);

    run(
        List.of(
            HOLDS_REJECTED, Map.of("expression", "case($.host == 'too-large' => $.host, _ => $)")));

    assertEquals(1, deadLetters.size());
    assertEquals("node-1", deadLetters.getFirst().getNodeId().toString());
    assertRead(1);
  }

  @Test
  void aFileIsReadAgainWhenTheDestinationWasDownForItsReleasedRecord() throws Exception {
    file(1, REJECTED, REJECTED, REJECTED);
    file(2, "c");
    sink = new BufferingTestSink(SENDS_AT_ONCE);
    beforeSending(
        REJECTED,
        () -> {
          throw new DestinationFailureException("destination down", null, List.of());
        });

    run(List.of(HOLDS_REJECTED));

    assertDeadLetters();
    assertRead(2);
  }

  @Test
  void aFileIsReadAgainWhenARecordNoNodeHeldIsRejectedAtOnce() throws Exception {
    file(1, REJECTED, REJECTED, REJECTED, "bad");
    file(2, "c");
    sink = new BufferingTestSink(SENDS_AT_ONCE, REJECTED, "bad");

    run(List.of(HOLDS_REJECTED));

    assertDeadLetters();
    assertRead(2);
  }

  @Test
  void aHeldRecordDoesNotHoldBackLaterFiles() throws Exception {
    int[] files = inOneBucket(4);
    file(files[0], REJECTED);
    file(files[1], "b");
    file(files[2], "c");
    file(files[3], "last");
    sink = new BufferingTestSink(SENDS_AT_ONCE);
    beforeSending("last", () -> events.add("last file"));

    run(List.of(HOLDS_REJECTED));

    assertEquals(
        List.of("read " + name(files[1]), "read " + name(files[2]), "last file"),
        events.subList(0, 3));
    // Nothing holds the watermark back any more, so the bucket is saved as without a Sample
    assertEquals(1, saves.size());
    String saved = saves.values().iterator().next();
    assertTrue(saved.contains(name(files[3])), saved);
    assertFalse(saved.contains(name(files[0])), saved);
  }

  @Test
  void aKilledRunHasReadTheFilesWithoutAHeldRecord() throws Exception {
    int[] files = inOneBucket(4);
    file(files[0], "a", REJECTED);
    file(files[1], "b");
    file(files[2], "killed");
    file(files[3], "d");
    sink = new BufferingTestSink(SENDS_AT_ONCE);
    beforeSending(
        "killed",
        () -> {
          runner.prepareForTermination(Instant.now().plusSeconds(10));
          source.requestStop();
        });

    run(List.of(HOLDS_REJECTED));

    assertRead(files[1], files[2]);
    sink = new BufferingTestSink(SENDS_AT_ONCE);
    run(List.of(HOLDS_REJECTED));
    assertEquals(List.of(List.of("a"), List.of("d"), List.of(REJECTED)), sink.sent);
    sink = new BufferingTestSink(SENDS_AT_ONCE);
    run(List.of(HOLDS_REJECTED));
    assertEquals(List.of(), sink.sent);
  }

  /** A sink reports a rejection once, so a store that is up again does not make up for it. */
  @ParameterizedTest
  @ValueSource(ints = {1, Integer.MAX_VALUE})
  void aStopWhileTheStoreIsDownLeavesTheFileUnreadAndEndsNormally(int failures) throws Exception {
    storeFailures = failures;
    file(1, REJECTED);
    file(2, REJECTED, REJECTED, "stop");
    sink = new BufferingTestSink(SENDS_AT_ONCE, REJECTED);
    beforeSending("stop", () -> source.requestStop());

    run(List.of(HOLDS_REJECTED));

    assertRead();
  }

  @Test
  void aStopWhileTheStoreIsDownForTheLastRecordsEndsNormally() throws Exception {
    storeFailures = Integer.MAX_VALUE;
    file(1, REJECTED, "stop");
    sink = new BufferingTestSink(SENDS_AT_ONCE, REJECTED);
    beforeSending("stop", () -> source.requestStop());

    run(List.of(HOLDS_REJECTED));

    assertRead();
  }

  @Test
  void aRejectedRecordThatCannotBeTracedStandsForItsBatch() throws Exception {
    file(1, REJECTED, "b");
    file(2, REJECTED, REJECTED, "c");
    sink = new BufferingTestSink(BUFFERS, REJECTED);

    run(List.of(HOLDS_REJECTED, Map.of("untraced", true)));

    assertDeadLetters("1/" + REJECTED, "1/b");
    assertRead(1, 2);
  }

  @Test
  void aRejectedRecordMadeFromSeveralStandsForItsBatch() throws Exception {
    file(1, "a", "b");
    sink = new BufferingTestSink(BUFFERS, REJECTED);

    run(List.of(HOLDS_REJECTED, Map.of("constant", REJECTED)));

    assertDeadLetters("1/a", "1/b");
    assertRead(1);
  }

  @Test
  void aFileThatFailsAfterALateRejectionHasNothingDeadLettered() throws Exception {
    String[] hosts = new String[5_600];
    Arrays.fill(hosts, "a");
    hosts[500] = REJECTED;
    hosts[5_500] = REJECTED;
    file(1, hosts);
    file(2, "c");
    sink = new BufferingTestSink(2500, REJECTED);

    run(List.of(sample("$.host == 'none'", 3)));

    assertDeadLetters();
    assertRead(2);
  }

  @Test
  void aFileThatFailedIsReadByTheNextRunAlthoughALaterOneIsRead() throws Exception {
    int[] files = inOneBucket(2);
    file(files[0], "bad");
    file(files[1], "c");
    sink = new BufferingTestSink(SENDS_AT_ONCE, "bad");
    run(List.of(HOLDS_REJECTED));
    assertRead(files[1]);

    sink = new BufferingTestSink(SENDS_AT_ONCE);
    run(List.of(HOLDS_REJECTED));

    assertEquals(List.of(List.of("bad")), sink.sent);
  }

  @Test
  void aStoreThatIsDownIsNotTriedForEveryRejection() throws Exception {
    storeFailures = 10;
    file(1, REJECTED, "b", REJECTED, REJECTED, REJECTED);
    sink = new BufferingTestSink(BUFFERS, REJECTED);

    assertThrows(DeadLetterNotStoredException.class, () -> run(List.of(HOLDS_REJECTED)));

    assertEquals(9, storeFailures);
  }

  @Test
  void aFileWaitsForItsRecordThatASecondSampleHolds() throws Exception {
    file(1, REJECTED);
    file(2, REJECTED, REJECTED);
    file(3, "last");
    sink = new BufferingTestSink(SENDS_AT_ONCE, REJECTED);
    beforeSending("last", () -> events.add("last file"));

    run(List.of(HOLDS_REJECTED, HOLDS_REJECTED));

    assertEquals("read f_2.jsonl", events.getFirst());
    assertTrue(events.indexOf("last file") < events.indexOf("read f_1.jsonl"), events::toString);
    assertDeadLetters("1/" + REJECTED);
    assertRead(1, 2, 3);
  }

  @Test
  void lateRejectionsOfALargeFileDoNotKeepItsRecordsInMemory() throws Exception {
    String[] hosts = new String[30_000];
    for (int i = 0; i < hosts.length; i++) {
      // Only in the batches of 1,000 that do not cause a write, so every rejection is late
      hosts[i] = i % 1000 == 500 && i / 1000 % 3 != 2 ? REJECTED : "a";
    }
    hosts[hosts.length - 1] = "last";
    file(1, hosts);
    sink = new BufferingTestSink(2500, REJECTED);
    long[] inMemory = {0};
    beforeSending("last", () -> inMemory[0] = BufferingTestSink.inMemory(sink.taken, 5_000));

    run(List.of(sample("$.host == 'none'", 3)));

    assertEquals(20, deadLetters.size());
    assertTrue(inMemory[0] <= 5_000, () -> inMemory[0] + " records in memory");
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

    assertTrue(events.indexOf("last file") < events.indexOf("read f_1.jsonl"), events::toString);
    assertRead(1, 2);
  }

  @ParameterizedTest
  @ValueSource(ints = {SENDS_AT_ONCE, BUFFERS})
  void noFileIsReadBeforeItsRejectedRecordIsStored(int batchSize) throws Exception {
    storeFailures = Integer.MAX_VALUE;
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
    beforeSending("pause", () -> pauseAndNoteWhatIsRead(whilePaused));

    run(List.of(HOLDS_REJECTED));

    assertEquals(List.of("paused", "read f_2.jsonl"), whilePaused);
    assertDeadLetters("1/" + REJECTED);
    assertRead(1, 2, 3);
  }

  @Test
  void aPauseWaitsForTheBufferedRecordsOfTheFilesRead() throws Exception {
    file(1, REJECTED);
    file(2, "c", "pause");
    file(3, "d");
    sink = new BufferingTestSink(BUFFERS);
    List<String> whilePaused = new CopyOnWriteArrayList<>();
    sink.beforeTaking =
        host -> {
          if (host.equals("pause")) pauseAndNoteWhatIsRead(whilePaused);
        };

    run(List.of(HOLDS_REJECTED));

    assertEquals(List.of("paused", "read f_2.jsonl"), whilePaused);
    assertRead(1, 2, 3);
  }

  @Test
  void aSinkThatGivesUpOnTheLastWritesWithoutAStopFailsTheRun() throws Exception {
    file(1, REJECTED);
    file(2, "b");
    sink = new BufferingTestSink(SENDS_AT_ONCE);
    beforeSending(REJECTED, () -> sink.givesUp = true);

    assertThrows(Exception.class, () -> run(List.of(HOLDS_REJECTED)));

    assertRead(2);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aStopWaitsAShortTimeForTheLastWrites(boolean answersInTime) throws Exception {
    file(1, REJECTED);
    file(2, "b");
    sink = new BufferingTestSink(SENDS_AT_ONCE);
    beforeSending(
        REJECTED,
        () -> {
          source.requestStop();
          try {
            Thread.sleep(answersInTime ? 1_000 : 6_000);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });

    run(List.of(HOLDS_REJECTED));

    if (answersInTime) {
      assertRead(1, 2);
    } else {
      assertRead(2);
    }
  }

  @Test
  void allOfManyLateRejectionsAreDeadLettered() throws Exception {
    file(1, manyLateRejections());
    sink = new BufferingTestSink(2500, REJECTED);

    run(List.of(sample("$.host == 'none'", 3)));

    assertEquals(1_200, deadLetters.size());
    assertRead(1);
  }

  /** The limit bounds the memory, so what is over it is dead-lettered although it is read again. */
  @Test
  void aFileThatFailsHasOnlyTheRejectionsOverTheLimitDeadLettered() throws Exception {
    String[] hosts = Arrays.copyOf(manyLateRejections(), 5_600);
    Arrays.fill(hosts, 3_000, 5_600, "a");
    hosts[5_500] = REJECTED;
    file(1, hosts);
    file(2, "c");
    sink = new BufferingTestSink(2500, REJECTED);

    run(List.of(sample("$.host == 'none'", 3)));

    assertEquals(200, deadLetters.size());
    assertRead(2);
  }

  /** 1,200 in the first two batches of 1,000; the third one causes the write. */
  private static String[] manyLateRejections() {
    String[] hosts = new String[3_000];
    Arrays.fill(hosts, "a");
    Arrays.fill(hosts, 0, 600, REJECTED);
    Arrays.fill(hosts, 1_000, 1_600, REJECTED);
    return hosts;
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

  private static String name(int number) {
    return "f_" + number + ".jsonl";
  }

  private int checkpointOf(int number) {
    return Partitioner.virtualBucket(root.toUri() + name(number));
  }

  /** Numbers of files that share a checkpoint, in the order they are read. */
  private int[] inOneBucket(int count) {
    return IntStream.iterate(1, number -> number + 1)
        .filter(number -> checkpointOf(number) == 0)
        .limit(count)
        .toArray();
  }

  private static Map<String, Object> sample(String condition, int rate) {
    return Map.of("rules", List.of(Map.of("condition", condition, "sampleRate", rate)));
  }

  private void pauseAndNoteWhatIsRead(List<String> whilePaused) {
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

  private void assertRead(int... files) {
    assertEquals(
        IntStream.of(files).mapToObj(number -> "read " + name(number)).sorted().toList(),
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
              samples
                  ? "sample"
                  : config.containsKey("expression")
                      ? "eval"
                      : String.valueOf(config.keySet().iterator().next()),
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
    try (var writers = mockStatic(DlqWriterFactory.class);
        var hooks =
            mockConstruction(
                ShutdownFlushHook.class,
                (hook, construction) ->
                    runner = (NoSourceDagRunner) construction.arguments().get(1))) {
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
    factories.put(
        "constant", wrap(CommandType.INTERMEDIATE_COMMAND, (id, context) -> new Constant(id)));
    factories.put(
        "untraced", wrap(CommandType.INTERMEDIATE_COMMAND, (id, context) -> new Untraced(id)));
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

  /** Returns the same record for every input. */
  private static final class Constant extends Untraced {
    private final RecordFleakData constant =
        (RecordFleakData) FleakData.wrap(Map.of("host", REJECTED));

    Constant(String nodeId) {
      super(nodeId);
    }

    @Override
    public ProcessResult process(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      int[] counts = new int[events.size()];
      Arrays.fill(counts, 1);
      ProcessResult result =
          new ProcessResult(Collections.nCopies(events.size(), constant), List.of());
      result.setOutputCountsByInput(counts);
      return result;
    }
  }

  /** Makes new records without saying which input each came from. */
  private static class Untraced extends ScalarCommand {
    Untraced(String nodeId) {
      super(nodeId, null, new NoopConfigParser(), new NoopConfigValidator());
    }

    @Override
    public ProcessResult process(
        List<RecordFleakData> events, String callingUser, ExecutionContext context) {
      return new ProcessResult(events.stream().map(RecordFleakData::deepCopy).toList(), List.of());
    }

    @Override
    protected List<RecordFleakData> processOneEvent(
        RecordFleakData event, String callingUser, ExecutionContext context) {
      throw new UnsupportedOperationException();
    }

    @Override
    public String commandName() {
      return "untraced";
    }

    @Override
    protected ExecutionContext createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      return () -> {};
    }
  }

  private final class RecordingDlqWriter extends DlqWriter {
    private final List<DeadLetter> buffered = new ArrayList<>();

    @Override
    protected void doWrite(DeadLetter deadLetter) {
      if (storeFailures-- > 0) {
        throw new DeadLetterNotStoredException("storage down", null);
      }
      buffered.add(deadLetter);
    }

    @Override
    public void flush() {
      deadLetters.addAll(buffered);
      buffered.forEach(letter -> events.add("dead letter"));
      buffered.clear();
    }

    @Override
    public void open() {}

    @Override
    public void close() {}
  }
}
