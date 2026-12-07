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
package io.fleak.zephflow.clistarter;

import static io.fleak.zephflow.lib.utils.JsonUtils.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.lib.utils.MiscUtils;
import io.fleak.zephflow.runner.RunSummary;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Created by bolei on 3/1/25 */
class MainTest {

  @Test
  public void testMainWritesRunSummaryFile(@TempDir Path tempDir) throws Exception {
    Path summaryFile = tempDir.resolve("run-summary.json");

    System.setProperty(Main.RUN_SUMMARY_FILE_SYS_PROP, summaryFile.toString());
    try {
      runMainWithStdioDag();
    } finally {
      System.clearProperty(Main.RUN_SUMMARY_FILE_SYS_PROP);
    }

    assertTrue(Files.exists(summaryFile), "run summary file should be written");
    Map<String, Object> payload =
        fromJsonString(Files.readString(summaryFile), new TypeReference<Map<String, Object>>() {});
    @SuppressWarnings("unchecked")
    Map<String, Object> counters = (Map<String, Object>) payload.get("counters");
    assertEquals(10, ((Number) counters.get("pipeline_input_event_count")).intValue());
    assertEquals(20, ((Number) counters.get("sink_output_count")).intValue());
    String summary = (String) payload.get("summary");
    assertTrue(summary.contains("input events: 10"), summary);
    assertTrue(summary.contains("output events: 20"), summary);
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> sinks = (List<Map<String, Object>>) payload.get("sinks");
    assertFalse(sinks.isEmpty(), "sinks should be listed");
    long sinkOutput =
        sinks.stream().mapToLong(sink -> ((Number) sink.get("outputCount")).longValue()).sum();
    assertEquals(20, sinkOutput);
    assertTrue(sinks.stream().allMatch(sink -> sink.get("nodeId") != null), sinks.toString());
    assertEquals(Set.of("counters", "summary", "sinks"), payload.keySet());
  }

  @Test
  public void testMainWritesProcessingErrorSample(@TempDir Path tempDir) throws Exception {
    Path summaryFile = tempDir.resolve("run-summary.json");
    String firstBadValue = "first" + "x".repeat(1000);
    String stdinJson =
        toJsonString(
            List.of(Map.of("s", firstBadValue), Map.of("s", "second"), Map.of("s", "third")));

    System.setProperty(Main.RUN_SUMMARY_FILE_SYS_PROP, summaryFile.toString());
    try {
      runMainWithDag("/test_dag_eval_failure.yml", stdinJson);
    } finally {
      System.clearProperty(Main.RUN_SUMMARY_FILE_SYS_PROP);
    }

    Map<String, Object> payload =
        fromJsonString(Files.readString(summaryFile), new TypeReference<Map<String, Object>>() {});
    @SuppressWarnings("unchecked")
    Map<String, Object> counters = (Map<String, Object>) payload.get("counters");
    assertEquals(3, ((Number) counters.get("pipeline_error_event_count")).intValue());
    String sample = (String) payload.get("processingErrorSample");
    assertTrue(sample.contains(firstBadValue.substring(0, 100)), sample);
    assertEquals(501, sample.length());
    assertTrue(sample.endsWith("…"), sample);
  }

  @Test
  public void testMainWritesStatsFile(@TempDir Path tempDir) throws Exception {
    Path statsFile = tempDir.resolve("stats.json");

    System.setProperty(Main.STATS_FILE_SYS_PROP, statsFile.toString());
    try {
      runMainWithStdioDag();
    } finally {
      System.clearProperty(Main.STATS_FILE_SYS_PROP);
    }

    Map<String, Object> payload =
        fromJsonString(Files.readString(statsFile), new TypeReference<Map<String, Object>>() {});
    @SuppressWarnings("unchecked")
    Map<String, Object> reportedSource =
        ((List<Map<String, Object>>) payload.get("sources")).getFirst();
    // the snapshot may be taken before or after stdin is read
    assertInstanceOf(Number.class, reportedSource.remove("consumedRecords"));
    Map<String, Object> stdinSource = new HashMap<>();
    stdinSource.put("nodeId", "a");
    stdinSource.put("backlog", null);
    stdinSource.put("backlogUnit", "records");
    stdinSource.put("partitionCount", null);
    assertEquals(
        Map.of(
            "sources",
            List.of(stdinSource),
            "bufferState",
            "EMPTY",
            "drainState",
            "RUNNING",
            "supportsDrain",
            true),
        payload);
  }

  @Test
  public void aDrainedRunIsMarkedInTheRunSummary(@TempDir Path tempDir) throws Exception {
    Path drainedFile = tempDir.resolve("drained.json");
    Path completedFile = tempDir.resolve("completed.json");

    Main.writeRunSummary(new RunSummary(Map.of()), true, drainedFile.toString());
    Main.writeRunSummary(new RunSummary(Map.of()), false, completedFile.toString());

    assertEquals(
        true,
        fromJsonString(Files.readString(drainedFile), new TypeReference<Map<String, Object>>() {})
            .get("drained"));
    assertFalse(
        fromJsonString(Files.readString(completedFile), new TypeReference<Map<String, Object>>() {})
            .containsKey("drained"));
  }

  @Test
  public void testMainWritesRunSummaryWhenPipelineFails(@TempDir Path tempDir) throws Exception {
    Path summaryFile = tempDir.resolve("run-summary.json");

    System.setProperty(Main.RUN_SUMMARY_FILE_SYS_PROP, summaryFile.toString());
    try {
      assertThrows(Exception.class, () -> runMainWithDag("/test_dag_unknown_command.yml", "[]"));
    } finally {
      System.clearProperty(Main.RUN_SUMMARY_FILE_SYS_PROP);
    }

    assertTrue(Files.exists(summaryFile), "run summary file should be written on failure too");
  }

  @Test
  public void testMain() throws Exception {
    String output = runMainWithStdioDag();

    List<String> lines = output.lines().toList();
    var objects =
        lines.stream()
            .filter(l -> l.startsWith("{\""))
            .map(l -> fromJsonString(l, new TypeReference<Map<String, Object>>() {}))
            .collect(Collectors.toSet());
    //noinspection unchecked
    Set<Map<String, Object>> expected =
        new HashSet<>(
            (List<Map<String, Object>>)
                ((Map<String, Object>)
                        fromJsonResource("/expected_output_stdio.json", new TypeReference<>() {}))
                    .get("d"));
    assertEquals(expected, objects);
  }

  @Test
  public void testMainThrottleDedup() throws Exception {
    // End-to-end: drive the throttle command through the real CLI (SPI registry + compiler +
    // runner). Key = host:status, allow 1 per key; within one batch only the first event per key
    // passes and the rest are dropped. (Period/reset + throttledCount are time-based and covered by
    // unit tests; a single batch does not advance the clock.)
    String output =
        runMainWithDag(
            "/test_dag_throttle.yml", MiscUtils.loadStringFromResource("/throttle_input.json"));

    Set<Map<String, Object>> actual =
        output
            .lines()
            .filter(l -> l.startsWith("{\""))
            .map(l -> fromJsonString(l, new TypeReference<Map<String, Object>>() {}))
            .collect(Collectors.toSet());
    //noinspection unchecked
    Set<Map<String, Object>> expected =
        new HashSet<>(
            (List<Map<String, Object>>)
                ((Map<String, Object>)
                        fromJsonResource(
                            "/expected_output_throttle.json", new TypeReference<>() {}))
                    .get("out"));
    assertEquals(expected, actual);
  }

  private static String runMainWithDag(String dagResource, String stdinJson) throws Exception {
    String dagDefBase64Str =
        MiscUtils.toBase64String(MiscUtils.loadStringFromResource(dagResource).getBytes());
    String[] args = {"-d", dagDefBase64Str, "-id", "test_job", "-s", "my_service", "-e", "my_env"};

    InputStream originalIn = System.in;
    PrintStream originalOut = System.out;
    try (InputStream in = new ByteArrayInputStream(stdinJson.getBytes());
        ByteArrayOutputStream testOut = new ByteArrayOutputStream();
        PrintStream psOut = new PrintStream(testOut)) {
      System.setIn(in);
      System.setOut(psOut);
      Main.main(args);
      return testOut.toString();
    } finally {
      System.setIn(originalIn);
      System.setOut(originalOut);
    }
  }

  private static String runMainWithStdioDag() throws Exception {
    String dagDefStr = MiscUtils.loadStringFromResource("/test_dag_stdio.yml");
    String dagDefBase64Str = MiscUtils.toBase64String(dagDefStr.getBytes());
    String[] args = {"-d", dagDefBase64Str, "-id", "test_job", "-s", "my_service", "-e", "my_env"};

    List<Map<String, Object>> sourceEvents = new ArrayList<>();
    for (int i = 0; i < 10; ++i) {
      sourceEvents.add(Map.of("num", i));
    }

    try (InputStream in =
            new ByteArrayInputStream(
                Objects.requireNonNull(toJsonString(sourceEvents)).getBytes());
        ByteArrayOutputStream testOut = new ByteArrayOutputStream();
        PrintStream psOut = new PrintStream(testOut)) {
      System.setIn(in);
      System.setOut(psOut);
      Main.main(args);
      return testOut.toString();
    }
  }
}
