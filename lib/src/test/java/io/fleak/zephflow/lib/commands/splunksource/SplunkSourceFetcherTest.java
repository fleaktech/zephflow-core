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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fleak.zephflow.lib.aws.TestCertificateAuthority;
import io.fleak.zephflow.lib.commands.source.NoCommitStrategy;
import io.fleak.zephflow.lib.commands.source.SourceLoopHarness;
import io.fleak.zephflow.lib.commands.splunksource.SplunkStub.Request;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.security.KeyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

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

      String job = "/services/search/v2/jobs/" + SplunkStub.SID;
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
                          "GET", "/services/server/info", parameters("output_mode", "json")),
                      new Request(
                          "POST",
                          "/services/search/v2/jobs",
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
                          "POST",
                          job + "/results",
                          parameters(
                              "offset",
                              "0",
                              "count",
                              "2",
                              "output_mode",
                              "json",
                              "segmentation",
                              "none")),
                      new Request(
                          "POST",
                          job + "/results",
                          parameters(
                              "offset",
                              "2",
                              "count",
                              "2",
                              "output_mode",
                              "json",
                              "segmentation",
                              "none")),
                      cancel(job)),
                  stub.requests()));
    }
  }

  @Test
  void aJobThatExpiredBetweenPagesFailsTheRunAsNotFullyRead() throws Exception {
    try (SplunkStub stub =
        new SplunkStub(List.of("{\"host\":\"a\"}", "{\"host\":\"b\"}", "{\"host\":\"c\"}"), 0)) {
      stub.expireTheJobAt(2);
      SplunkSourceDto.Config config = config(stub);
      config.setBatchSize(2);
      var source =
          SourceLoopHarness.source(
              fetcher(stub, config),
              SourceLoopHarness.<Map<String, String>>oneEventPerRecord(),
              null);

      Exception failure =
          assertThrows(
              Exception.class,
              () -> source.execute("user", SourceLoopHarness.failing(record -> false)));

      assertEquals(
          "Not all input was read (events read: 2 of 3): Splunk answered reading the search results"
              + " with HTTP 404.",
          failure.getMessage());
    }
  }

  @ParameterizedTest
  @CsvSource({"2,false,2", "0,false,0", "2,true,2"})
  void resultsThatStopBeforeTheTotalFailTheRunAsNotFullyRead(
      int from, boolean withoutContent, int read) throws Exception {
    assertEquals(
        "Not all input was read (events read: "
            + read
            + " of 3): Splunk returned no results at offset "
            + read
            + ".",
        runFailureOf(from, Integer.MAX_VALUE, withoutContent, new CopyOnWriteArrayList<>()));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aPageThatIsEmptyForAMomentIsAskedForAgain(boolean withoutContent) throws Exception {
    List<Map<String, String>> read = new CopyOnWriteArrayList<>();

    assertNull(runFailureOf(0, 2, withoutContent, read));
    assertEquals(List.of(Map.of("host", "a"), Map.of("host", "b"), Map.of("host", "c")), read);
  }

  /** The message a run over three results fails with, or null when it succeeds. */
  private static String runFailureOf(
      int emptyFrom, int emptyPages, boolean withoutContent, List<Map<String, String>> read)
      throws Exception {
    try (SplunkStub stub =
        new SplunkStub(List.of("{\"host\":\"a\"}", "{\"host\":\"b\"}", "{\"host\":\"c\"}"), 0)) {
      stub.answerWithoutResults(emptyFrom, emptyPages, withoutContent);
      SplunkSourceDto.Config config = config(stub);
      config.setBatchSize(2);
      SplunkSourceFetcher fetcher = new SplunkSourceFetcher(config, connect(stub), 1);
      return assertTimeoutPreemptively(
          Duration.ofSeconds(10),
          () -> {
            try {
              while (!fetcher.isExhausted()) {
                read.addAll(fetcher.fetch());
              }
              return null;
            } catch (RuntimeException e) {
              return e.getMessage();
            } finally {
              fetcher.close();
            }
          });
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
      boolean cancelledBeforeClose = stub.requests().contains(cancel());
      fetcher.close();

      assertAll(
          () ->
              assertEquals(
                  "Splunk job timed out after 1500 ms (job ID: " + SplunkStub.SID + ")",
                  failure.getCause().getMessage()),
          () -> assertTrue(cancelledBeforeClose));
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
                  List.of("/services/auth/login", "/services/server/info"),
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
  void baseKeepsTheSchemeHostAndPortOfTheUrlAsTheValidatorReadsIt() {
    assertEquals(
        List.of(
            "https://splunk.example.com:8089",
            "https://splunk.example.com",
            "http://splunk.example.com:8000",
            "https://splunk_local:8089"),
        Stream.of(
                "https://splunk.example.com:8089",
                "https://splunk.example.com",
                "http://splunk.example.com:8000/en-US/app",
                "https://splunk_local:8089")
            .map(url -> String.valueOf(SplunkSearchClient.base(url)))
            .toList());
  }

  @Test
  void aUrlWithoutAHostIsRefusedBeforeAnyConnection() {
    Exception failure =
        assertThrows(
            Exception.class,
            () -> SplunkSearchClient.connect("https:///services", false, CREDENTIAL));

    assertEquals("The Splunk URL has no host.", failure.getMessage());
  }

  @Test
  void theLegacySearchApiIsUsedBeforeTheVersionsThatHaveTheNewOne() throws Exception {
    List<List<String>> paths = new ArrayList<>();
    for (List<String> version :
        List.of(
            List.of("9.0.1", "enterprise"),
            List.of("9.0.2208", "cloud"),
            List.of("9.0.2209", "cloud"),
            List.of("9.0.2", "enterprise"))) {
      try (SplunkStub stub =
          new SplunkStub(List.of("{\"host\":\"web-1\"}"), 0)
              .runningVersion(version.get(0), version.get(1))) {
        SplunkSourceFetcher fetcher = fetcher(stub, config(stub));
        List<Map<String, String>> records = fetcher.fetch();
        fetcher.close();
        paths.add(
            List.of(
                String.valueOf(records),
                stub.requests().stream()
                    .filter(request -> request.path().endsWith("/results"))
                    .map(request -> request.method() + " " + request.path())
                    .findFirst()
                    .orElse("none")));
      }
    }

    String legacy = "/services/search/jobs/" + SplunkStub.SID + "/results";
    String v2 = "/services/search/v2/jobs/" + SplunkStub.SID + "/results";
    assertEquals(
        List.of(
            List.of("[{host=web-1}]", "GET " + legacy),
            List.of("[{host=web-1}]", "GET " + legacy),
            List.of("[{host=web-1}]", "POST " + v2),
            List.of("[{host=web-1}]", "POST " + v2)),
        paths);
  }

  @Test
  void aFailedJobFailsWithAFixedSentence() throws Exception {
    try (SplunkStub stub = new SplunkStub(List.of(), 0)) {
      stub.failTheJob();
      SplunkSourceFetcher fetcher = fetcher(stub, config(stub));

      RuntimeException failure =
          assertTimeoutPreemptively(
              Duration.ofSeconds(5), () -> assertThrows(RuntimeException.class, fetcher::fetch));
      fetcher.close();

      assertEquals(
          "The Splunk search job failed. Check the search query and the time range.",
          failure.getCause().getMessage());
    }
  }

  @Test
  void aStalledStatusOrCancelCannotHoldTheSourceBeyondTheReadTimeout() throws Exception {
    try (SplunkStub stub = new SplunkStub(List.of(), 0)) {
      stub.stallStatusFor(10_000);
      stub.stallCancelFor(10_000);
      SplunkSourceDto.Config config = config(stub);
      config.setJobInitTimeoutMs(1_000L);
      SplunkSourceFetcher fetcher =
          new SplunkSourceFetcher(
              config,
              SplunkSearchClient.connect(stub.url(), false, CREDENTIAL, Duration.ofMillis(500)));

      assertTimeoutPreemptively(
          Duration.ofSeconds(5),
          () -> {
            assertThrows(RuntimeException.class, fetcher::fetch);
            fetcher.close();
          });
    }
  }

  @Test
  void aMalformedAnswerFailsWithoutItsText() throws Exception {
    try (SplunkStub stub = new SplunkStub(List.of(), 0)) {
      stub.answerLoginWithBody("<html>" + SplunkStub.BODY_MARKER + " proxy says no</html>");

      Exception failure = assertThrows(Exception.class, () -> connect(stub));

      assertAll(
          () ->
              assertEquals(
                  "Splunk answered the login with something other than JSON.",
                  failure.getMessage()),
          () -> assertNoMarker(List.of(ExceptionUtils.getStackTrace(failure))));
    }
  }

  @Test
  void closeCancelsTheJobAlsoWhenTheThreadIsInterrupted() throws Exception {
    try (SplunkStub stub = new SplunkStub(List.of(), Integer.MAX_VALUE)) {
      SplunkSourceDto.Config config = config(stub);
      config.setJobInitTimeoutMs(500L);
      SplunkSourceFetcher fetcher = fetcher(stub, config);
      assertThrows(RuntimeException.class, fetcher::fetch);
      int cancelsBefore = (int) stub.requests().stream().filter(cancel()::equals).count();

      Thread.currentThread().interrupt();
      fetcher.close();
      boolean stillInterrupted = Thread.interrupted();

      assertEquals(
          List.of(cancelsBefore + 1, true),
          List.of(
              (int) stub.requests().stream().filter(cancel()::equals).count(), stillInterrupted));
    }
  }

  @Test
  void credentialsWithSpecialCharactersAreSentAsTheyAre() throws Exception {
    String username = "usér name&x=1+2%";
    String password = "pässword &=+%/?#";
    try (SplunkStub stub =
        new SplunkStub(List.of("{\"host\":\"web-1\"}"), 0)
            .acceptingCredential(username, password)) {
      SplunkSourceFetcher fetcher =
          new SplunkSourceFetcher(
              config(stub),
              SplunkSearchClient.connect(
                  stub.url(), false, new UsernamePasswordCredential(username, password)));

      List<Map<String, String>> records = fetcher.fetch();
      fetcher.close();

      assertEquals(List.of(Map.of("host", "web-1")), records);
    }
  }

  @Test
  void resultValuesThatAreNotStringsAreReadAsText() throws Exception {
    try (SplunkStub stub =
        new SplunkStub(
            List.of(
                "{\"host\":\"web-1\",\"bytes\":1024,\"ratio\":2.5,\"ok\":true,\"gone\":null,\"tags\":[1,\"a\",null]}"),
            0)) {
      SplunkSourceFetcher fetcher = fetcher(stub, config(stub));

      List<Map<String, String>> records =
          assertTimeoutPreemptively(Duration.ofSeconds(5), fetcher::fetch);
      fetcher.close();

      assertEquals(
          List.of(
              Map.of(
                  "host", "web-1", "bytes", "1024", "ratio", "2.5", "ok", "true", "tags", "1,a")),
          records);
    }
  }

  @Test
  void aStatusWithoutContentIsAskedAgain() throws Exception {
    try (SplunkStub stub = new SplunkStub(List.of("{\"host\":\"web-1\"}"), 0)) {
      stub.answerTheFirstStatusWithoutContent();
      SplunkSourceFetcher fetcher = fetcher(stub, config(stub));

      List<Map<String, String>> records = fetcher.fetch();
      fetcher.close();

      assertEquals(List.of(Map.of("host", "web-1")), records);
    }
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
    return cancel("/services/search/v2/jobs/" + SplunkStub.SID);
  }

  private static Request cancel(String job) {
    return new Request(
        "POST", job + "/control", parameters("action", "cancel", "output_mode", "json"));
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

  @Test
  void nestedValuesAreReadAsTheirJsonTextWithinOneRecord() throws Exception {
    try (SplunkStub stub =
        new SplunkStub(
            List.of(
                "{\"host\":\"a\",\"tags\":[\"x\",{\"k\":\"v\"}]}",
                "{\"outer\":{\"x\":\"1\"},\"after\":\"kept\"}"),
            0)) {
      SplunkSourceFetcher fetcher = fetcher(stub, config(stub));

      List<Map<String, String>> records =
          assertTimeoutPreemptively(Duration.ofSeconds(5), fetcher::fetch);
      fetcher.close();

      assertEquals(
          List.of(
              Map.of("host", "a", "tags", "x,{\"k\":\"v\"}"),
              Map.of("outer", "{\"x\":\"1\"}", "after", "kept")),
          records);
    }
  }

  @Test
  void aSessionKeyThatCannotBeSentFailsWithoutIt() throws Exception {
    try (SplunkStub stub = new SplunkStub(List.of(), 0)) {
      stub.answerLoginWithBody("{\"sessionKey\":\"secret-key\\r\\nInjected: yes\"}");

      Exception failure = assertThrows(Exception.class, () -> connect(stub));

      assertEquals(
          List.of("Splunk answered the login with a session key that cannot be sent.", false),
          List.of(
              failure.getMessage(), ExceptionUtils.getStackTrace(failure).contains("secret-key")));
    }
  }

  @Test
  void theSearchApiIsChosenSafelyFromWhatTheServerInfoSays() {
    assertEquals(
        List.of(false, true, false, true, true, false, true, true, false),
        Stream.of(
                Arrays.asList(null, "enterprise"),
                Arrays.asList("9.0.10", null),
                Arrays.asList("9.0.1", null),
                Arrays.asList(" 9.0.10 ", "enterprise"),
                Arrays.asList("v9.0.10", "enterprise"),
                Arrays.asList("2\nbuild", "enterprise"),
                Arrays.asList("9.0.2-build", "enterprise"),
                Arrays.asList("9.0.2209", "cloud"),
                Arrays.asList("9.0.2208", "cloud"))
            .map(info -> SplunkSearchClient.searchApiIsV2(info.get(0), info.get(1)))
            .toList());
  }

  @Test
  void aDoneJobWithoutAResultCountIsReadUntilAShortPage() throws Exception {
    try (SplunkStub stub =
        new SplunkStub(List.of("{\"host\":\"web-1\"}", "{\"host\":\"web-2\"}"), 0)) {
      stub.answerDoneStatusWith("\"isDone\":\"1\",\"isFailed\":\"0\",\"dispatchState\":\"DONE\"");
      SplunkSourceDto.Config config = config(stub);
      config.setBatchSize(5);
      SplunkSourceFetcher fetcher = fetcher(stub, config);

      List<Map<String, String>> records =
          assertTimeoutPreemptively(Duration.ofSeconds(5), fetcher::fetch);
      boolean exhausted = fetcher.isExhausted();
      fetcher.close();

      assertEquals(
          List.of(List.of(Map.of("host", "web-1"), Map.of("host", "web-2")), true),
          List.of(records, exhausted));
    }
  }

  @Test
  void anInterruptWhilePollingEndsTheFetch() throws Exception {
    try (SplunkStub stub = new SplunkStub(List.of(), Integer.MAX_VALUE)) {
      SplunkSourceDto.Config config = config(stub);
      config.setJobInitTimeoutMs(0L);
      SplunkSourceFetcher fetcher = fetcher(stub, config);
      List<Object> outcome = new CopyOnWriteArrayList<>();
      Thread fetching =
          Thread.ofVirtual()
              .start(
                  () -> {
                    try {
                      fetcher.fetch();
                      outcome.add("returned");
                    } catch (RuntimeException failed) {
                      outcome.add("failed");
                    }
                    outcome.add(Thread.currentThread().isInterrupted());
                  });
      Thread.sleep(1_500);
      fetching.interrupt();
      fetching.join(5_000);
      fetcher.close();

      assertEquals(List.of("failed", true), outcome);
    }
  }

  @Test
  void aConnectionIsDisconnectedAlsoWhenItsCallFails() throws Exception {
    TestCertificateAuthority authority = TestCertificateAuthority.create("splunk-test");
    SSLSocketFactory trustingTheAuthority = trusting(authority);
    try (SplunkStub stub =
        new SplunkStub(List.of(), 0, authority.serverContextForDnsName("localhost"))) {
      List<String> disconnected = new CopyOnWriteArrayList<>();
      SplunkSearchClient.ConnectionOpener failing =
          url ->
              new FailingConnection(
                  (HttpURLConnection) url.openConnection(), trustingTheAuthority, disconnected);
      SplunkSearchClient client =
          SplunkSearchClient.connect(
              stub.url(), CREDENTIAL, trustingTheAuthority, true, Duration.ofSeconds(10), failing);
      FailingConnection.failOutputFor("/services/search");
      FailingConnection.failResponseCodeFor("/control");

      assertThrows(IOException.class, () -> client.createJob("search index=main", null, null));
      assertThrows(IOException.class, () -> client.cancel(SplunkStub.SID));
      FailingConnection.reset();

      assertEquals(
          List.of(true, true),
          List.of(
              disconnected.stream().anyMatch(path -> path.endsWith("/jobs")),
              disconnected.stream().anyMatch(path -> path.endsWith("/control"))));
    }
  }

  private static SSLSocketFactory trusting(TestCertificateAuthority authority) throws Exception {
    KeyStore trusted = KeyStore.getInstance("PKCS12");
    trusted.load(null, null);
    trusted.setCertificateEntry("authority", authority.certificate());
    TrustManagerFactory trust =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    trust.init(trusted);
    SSLContext context = SSLContext.getInstance("TLSv1.3");
    context.init(null, trust.getTrustManagers(), null);
    return context.getSocketFactory();
  }

  /** A connection that fails where it is told to, and remembers that it was disconnected. */
  private static final class FailingConnection extends HttpURLConnection {
    private static volatile String failOutputFor = "\u0000";
    private static volatile String failResponseCodeFor = "\u0000";
    private final HttpURLConnection delegate;
    private final List<String> disconnected;

    FailingConnection(
        HttpURLConnection delegate, SSLSocketFactory sockets, List<String> disconnected) {
      super(delegate.getURL());
      this.delegate = delegate;
      this.disconnected = disconnected;
      if (delegate instanceof HttpsURLConnection https) {
        https.setSSLSocketFactory(sockets);
      }
    }

    static void failOutputFor(String path) {
      failOutputFor = path;
    }

    static void failResponseCodeFor(String path) {
      failResponseCodeFor = path;
    }

    static void reset() {
      failOutputFor = "\u0000";
      failResponseCodeFor = "\u0000";
    }

    @Override
    public void setRequestMethod(String method) throws java.net.ProtocolException {
      delegate.setRequestMethod(method);
    }

    @Override
    public void setRequestProperty(String key, String value) {
      delegate.setRequestProperty(key, value);
    }

    @Override
    public void setDoOutput(boolean doOutput) {
      delegate.setDoOutput(doOutput);
    }

    @Override
    public void setFixedLengthStreamingMode(int length) {
      delegate.setFixedLengthStreamingMode(length);
    }

    @Override
    public void setInstanceFollowRedirects(boolean follow) {
      delegate.setInstanceFollowRedirects(follow);
    }

    @Override
    public void setUseCaches(boolean useCaches) {
      delegate.setUseCaches(useCaches);
    }

    @Override
    public void setConnectTimeout(int timeout) {
      delegate.setConnectTimeout(timeout);
    }

    @Override
    public void setReadTimeout(int timeout) {
      delegate.setReadTimeout(timeout);
    }

    @Override
    public OutputStream getOutputStream() throws IOException {
      if (getURL().getPath().endsWith(failOutputFor)
          || getURL().getPath().contains(failOutputFor + "/")) {
        throw new IOException("the request could not be written");
      }
      return delegate.getOutputStream();
    }

    @Override
    public int getResponseCode() throws IOException {
      if (getURL().getPath().endsWith(failResponseCodeFor)) {
        throw new IOException("the answer could not be read");
      }
      return delegate.getResponseCode();
    }

    @Override
    public InputStream getInputStream() throws IOException {
      return delegate.getInputStream();
    }

    @Override
    public void connect() throws IOException {
      delegate.connect();
    }

    @Override
    public boolean usingProxy() {
      return false;
    }

    @Override
    public void disconnect() {
      disconnected.add(getURL().getPath());
      delegate.disconnect();
    }
  }
}
