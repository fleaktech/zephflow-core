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
package io.fleak.zephflow.lib.commands.splunksource;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fleak.zephflow.lib.commands.source.NoCommitStrategy;
import io.fleak.zephflow.lib.commands.splunksource.SplunkStub.Request;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

class SplunkSourceFetcherTest {

  private static final UsernamePasswordCredential CREDENTIAL =
      new UsernamePasswordCredential(SplunkStub.USERNAME, SplunkStub.PASSWORD);

  @Test
  void readsEveryPageAtTheBatchOffsetsAfterTheJobIsDone() throws Exception {
    try (SplunkStub stub =
        new SplunkStub(
            List.of("{\"host\":\"server1\"}", "{\"host\":\"server2\"}", "{\"host\":\"server3\"}"),
            2)) {
      SplunkSourceDto.Config config = config(stub);
      config.setBatchSize(2);
      config.setEarliestTime("-24h");
      config.setLatestTime("now");
      SplunkSourceFetcher fetcher = fetcher(stub, config);

      List<List<Map<String, String>>> batches = new ArrayList<>();
      batches.add(fetcher.fetch());
      boolean exhaustedAfterFirst = fetcher.isExhausted();
      batches.add(fetcher.fetch());
      boolean exhaustedAfterSecond = fetcher.isExhausted();
      batches.add(fetcher.fetch());
      fetcher.close();

      String job = "/services/search/jobs/" + SplunkStub.SID;
      assertAll(
          () ->
              assertEquals(
                  List.of(
                      List.of(Map.of("host", "server1"), Map.of("host", "server2")),
                      List.of(Map.of("host", "server3")),
                      List.of()),
                  batches),
          () -> assertFalse(exhaustedAfterFirst),
          () -> assertTrue(exhaustedAfterSecond),
          () ->
              assertEquals(
                  List.of(
                      new Request(
                          "POST",
                          "/services/auth/login",
                          parameters(
                              "username",
                              SplunkStub.USERNAME,
                              "password",
                              SplunkStub.PASSWORD,
                              "output_mode",
                              "json")),
                      new Request(
                          "POST",
                          "/services/search/jobs",
                          parameters(
                              "search",
                              "search index=main",
                              "earliest_time",
                              "-24h",
                              "latest_time",
                              "now",
                              "output_mode",
                              "json")),
                      new Request("GET", job, parameters("output_mode", "json")),
                      new Request("GET", job, parameters("output_mode", "json")),
                      new Request("GET", job, parameters("output_mode", "json")),
                      new Request(
                          "GET",
                          job + "/results",
                          parameters("offset", "0", "count", "2", "output_mode", "json")),
                      new Request(
                          "GET",
                          job + "/results",
                          parameters("offset", "2", "count", "2", "output_mode", "json")),
                      cancel()),
                  stub.requests()));
    }
  }

  @Test
  void keepsTheFlatteningOfTheSplunkSdkReader() throws Exception {
    try (SplunkStub stub =
        new SplunkStub(
            List.of(
                "{\"host\":\"web-1\",\"tags\":[\"error\",\"auth\"],\"bytes\":\"1024\",\"ok\":\"true\","
                    + "\"_raw\":\"GET /login 401\",\"_time\":\"2026-12-01T10:00:00.000+00:00\"}",
                "{\"host\":\"web-2\",\"_raw\":\"line two\"}"),
            0)) {
      SplunkSourceFetcher fetcher = fetcher(stub, config(stub));

      List<Map<String, String>> records = fetcher.fetch();
      fetcher.close();

      assertEquals(
          List.of(
              Map.of(
                  "host",
                  "web-1",
                  "tags",
                  "error,auth",
                  "bytes",
                  "1024",
                  "ok",
                  "true",
                  "_raw",
                  "GET /login 401",
                  "_time",
                  "2026-12-01T10:00:00.000+00:00"),
              Map.of("host", "web-2", "_raw", "line two")),
          records);
    }
  }

  @Test
  void cancelsTheJobWhenItIsNotDoneInTime() throws Exception {
    try (SplunkStub stub = new SplunkStub(List.of(), Integer.MAX_VALUE)) {
      SplunkSourceDto.Config config = config(stub);
      config.setJobInitTimeoutMs(1500L);
      SplunkSourceFetcher fetcher = fetcher(stub, config);

      RuntimeException failure = assertThrows(RuntimeException.class, fetcher::fetch);
      fetcher.close();

      assertAll(
          () ->
              assertEquals(
                  "Splunk job timed out after 1500 ms (job ID: " + SplunkStub.SID + ")",
                  failure.getCause().getMessage()),
          () -> assertTrue(stub.requests().contains(cancel())));
    }
  }

  @Test
  void closeReleasesTheClientWhenTheCancelFails() throws Throwable {
    try (SplunkStub stub = new SplunkStub(List.of(), 0)) {
      stub.answerCancelWith(500);
      Set<Thread> threadsBefore = Thread.getAllStackTraces().keySet();
      SplunkSourceFetcher fetcher = fetcher(stub, config(stub));
      fetcher.fetch();

      List<String> logs = logsOf(fetcher::close);

      assertAll(
          () -> assertTrue(stub.requests().contains(cancel())),
          () -> assertEquals(Set.of(), newLiveThreads(threadsBefore)),
          () -> assertNoMarker(logs));
    }
  }

  @Test
  void closeWithoutAJobOnlyReleasesTheClient() throws Exception {
    try (SplunkStub stub = new SplunkStub(List.of(), 0)) {
      Set<Thread> threadsBefore = Thread.getAllStackTraces().keySet();
      SplunkSourceFetcher fetcher = fetcher(stub, config(stub));

      fetcher.close();

      assertAll(
          () ->
              assertEquals(
                  List.of("/services/auth/login"),
                  stub.requests().stream().map(Request::path).toList()),
          () -> assertEquals(Set.of(), newLiveThreads(threadsBefore)));
    }
  }

  @Test
  void refusedLoginFailsWithAFixedSentenceAndNoBody() throws Throwable {
    try (SplunkStub stub = new SplunkStub(List.of(), 0)) {
      stub.answerLoginWith(401);
      Set<Thread> threadsBefore = Thread.getAllStackTraces().keySet();
      List<Exception> failures = new ArrayList<>();

      List<String> logs =
          logsOf(() -> failures.add(assertThrows(Exception.class, () -> connect(stub))));

      assertAll(
          () ->
              assertEquals(
                  "Splunk refused the username or password (HTTP 401).",
                  failures.getFirst().getMessage()),
          () -> assertNoMarker(List.of(ExceptionUtils.getStackTrace(failures.getFirst()))),
          () -> assertNoMarker(logs),
          () -> assertEquals(Set.of(), newLiveThreads(threadsBefore)));
    }
  }

  @Test
  void redirectIsNotFollowed() throws Exception {
    try (SplunkStub stub = new SplunkStub(List.of(), 0)) {
      stub.answerLoginWith(302);

      Exception failure = assertThrows(Exception.class, () -> connect(stub));

      assertAll(
          () ->
              assertEquals(
                  "Splunk answered the login with a redirect (HTTP 302), which is not followed.",
                  failure.getMessage()),
          () -> assertEquals(1, stub.requests().size()));
    }
  }

  @Test
  void otherFailureNamesTheStepAndTheStatusOnly() throws Exception {
    try (SplunkStub stub = new SplunkStub(List.of(), 0)) {
      stub.answerLoginWith(503);

      Exception failure = assertThrows(Exception.class, () -> connect(stub));

      assertEquals("Splunk answered the login with HTTP 503.", failure.getMessage());
    }
  }

  @Test
  void baseKeepsTheSchemeHostAndPortOfTheUrl() {
    assertEquals(
        List.of(
            URI.create("https://splunk.example.com:8089"),
            URI.create("https://splunk.example.com"),
            URI.create("http://splunk.example.com:8000")),
        List.of(
            SplunkSearchClient.base("https://splunk.example.com:8089"),
            SplunkSearchClient.base("https://splunk.example.com"),
            SplunkSearchClient.base("http://splunk.example.com:8000/en-US/app")));
  }

  @Test
  void commitStrategyIsNoCommit() throws Exception {
    try (SplunkStub stub = new SplunkStub(List.of(), 0)) {
      SplunkSourceFetcher fetcher = fetcher(stub, config(stub));

      assertEquals(NoCommitStrategy.INSTANCE, fetcher.commitStrategy());
      fetcher.close();
    }
  }

  private static SplunkSourceDto.Config config(SplunkStub stub) {
    return SplunkSourceDto.Config.builder()
        .splunkUrl(stub.url())
        .searchQuery("search index=main")
        .credentialId("splunk-cred")
        .build();
  }

  private static SplunkSourceFetcher fetcher(SplunkStub stub, SplunkSourceDto.Config config)
      throws Exception {
    return new SplunkSourceFetcher(config, connect(stub));
  }

  private static SplunkSearchClient connect(SplunkStub stub) throws Exception {
    return SplunkSearchClient.connect(stub.url(), false, CREDENTIAL);
  }

  private static Request cancel() {
    return new Request(
        "POST",
        "/services/search/jobs/" + SplunkStub.SID + "/control",
        parameters("action", "cancel", "output_mode", "json"));
  }

  private static Map<String, String> parameters(String... keysAndValues) {
    Map<String, String> parameters = new LinkedHashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2) {
      parameters.put(keysAndValues[i], keysAndValues[i + 1]);
    }
    return parameters;
  }

  /** The HTTP client threads started since {@code before} that are still alive after a grace. */
  private static Set<Thread> newLiveThreads(Set<Thread> before) throws InterruptedException {
    Set<Thread> threads = new HashSet<>(Thread.getAllStackTraces().keySet());
    threads.removeAll(before);
    threads.removeIf(thread -> !thread.getName().startsWith("HttpClient"));
    for (Thread thread : threads) {
      thread.join(Duration.ofSeconds(5));
    }
    threads.removeIf(thread -> !thread.isAlive());
    return threads;
  }

  private static void assertNoMarker(List<String> texts) {
    assertEquals(
        List.of(), texts.stream().filter(text -> text.contains(SplunkStub.BODY_MARKER)).toList());
  }

  private static List<String> logsOf(Executable action) throws Throwable {
    LoggerContext loggerContext = (LoggerContext) LogManager.getContext(false);
    LoggerConfig root = loggerContext.getConfiguration().getRootLogger();
    Level level = root.getLevel();
    List<String> output = new CopyOnWriteArrayList<>();
    AbstractAppender appender =
        new AbstractAppender("splunk-log-capture", null, null, false, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            output.add(
                event.getMessage().getFormattedMessage()
                    + (event.getThrown() == null
                        ? ""
                        : "\n" + ExceptionUtils.getStackTrace(event.getThrown())));
          }
        };
    appender.start();
    root.addAppender(appender, Level.ALL, null);
    root.setLevel(Level.ALL);
    loggerContext.updateLoggers();
    try {
      action.execute();
    } finally {
      root.removeAppender(appender.getName());
      root.setLevel(level);
      loggerContext.updateLoggers();
      appender.stop();
    }
    return output;
  }
}
