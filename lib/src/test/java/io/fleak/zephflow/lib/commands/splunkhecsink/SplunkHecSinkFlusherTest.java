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
package io.fleak.zephflow.lib.commands.splunkhecsink;

import static io.fleak.zephflow.lib.utils.MiscUtils.FIELD_NAME_INDEX;
import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.api.structure.StringPrimitiveFleakData;
import io.fleak.zephflow.lib.commands.sink.ChronicleStoreForward;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.SinkStoreForward;
import io.fleak.zephflow.lib.deadletter.DeadLetter;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.utils.TestHostsResolverProvider;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import okhttp3.OkHttpClient;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SplunkHecSinkFlusherTest {

  private static final String SUCCESS = "{\"text\":\"Success\",\"code\":0}";

  private FakeHec hec;
  private ChronicleStoreForward store;

  @TempDir Path storeDir;

  @AfterEach
  void tearDown() {
    if (store != null) {
      store.close();
    }
    if (hec != null) {
      hec.close();
    }
    Thread.interrupted();
  }

  private record Reply(int status, String body) {
    static final Reply NO_RESPONSE = new Reply(-1, null);

    static Reply ok() {
      return new Reply(200, SUCCESS);
    }

    static Reply hec(int status, int code, String text) {
      return new Reply(status, "{\"text\":\"" + text + "\",\"code\":" + code + "}");
    }
  }

  private record FakeHec(
      HttpServer server, List<List<String>> requests, CountDownLatch firstRequest)
      implements AutoCloseable {

    static FakeHec replying(Function<List<String>, Reply> handler) throws IOException {
      return replying(new InetSocketAddress("127.0.0.1", 0), handler);
    }

    static FakeHec replying(InetSocketAddress address, Function<List<String>, Reply> handler)
        throws IOException {
      HttpServer server = HttpServer.create(address, 0);
      List<List<String>> requests = Collections.synchronizedList(new ArrayList<>());
      CountDownLatch firstRequest = new CountDownLatch(1);
      server.createContext(
          "/services/collector/event",
          exchange -> {
            String body =
                new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            List<String> lines = Arrays.stream(body.split("\n")).filter(l -> !l.isEmpty()).toList();
            requests.add(lines);
            firstRequest.countDown();
            respond(exchange, handler.apply(lines));
          });
      server.start();
      return new FakeHec(server, requests, firstRequest);
    }

    private static void respond(HttpExchange exchange, Reply reply) throws IOException {
      if (reply == Reply.NO_RESPONSE) {
        exchange.close();
        return;
      }
      byte[] out = reply.body().getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(reply.status(), out.length);
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(out);
      }
    }

    String url() {
      return url("127.0.0.1");
    }

    String url(String host) {
      return "http://" + host + ":" + port() + "/services/collector/event";
    }

    int port() {
      return server.getAddress().getPort();
    }

    List<Integer> requestSizes() {
      synchronized (requests) {
        return requests.stream().map(List::size).toList();
      }
    }

    @Override
    public void close() {
      server.stop(0);
    }
  }

  private static class RecordingCounter implements FleakCounter {
    final AtomicLong total = new AtomicLong();

    @Override
    public void increase(Map<String, String> additionalTags) {
      total.incrementAndGet();
    }

    @Override
    public void increase(long n, Map<String, String> additionalTags) {
      total.addAndGet(n);
    }
  }

  private static class RecordingDlqWriter extends DlqWriter {
    final List<DeadLetter> deadLetters = Collections.synchronizedList(new ArrayList<>());

    @Override
    protected void doWrite(DeadLetter deadLetter) {
      deadLetters.add(deadLetter);
    }

    @Override
    public void open() {}

    @Override
    public void close() {}
  }

  private final RecordingCounter sinkOutputCounter = new RecordingCounter();
  private final RecordingCounter outputSizeCounter = new RecordingCounter();
  private final RecordingCounter sinkErrorCounter = new RecordingCounter();
  private final RecordingDlqWriter dlqWriter = new RecordingDlqWriter();

  private SplunkHecSinkFlusher flusher(int batchSize) {
    return flusher(batchSize, null);
  }

  private SplunkHecSinkFlusher fastRetryingFlusher(int batchSize) {
    return fastRetryingFlusher(
        hec.url(), SplunkHecSinkCommand.buildHttpClient(true), batchSize, null);
  }

  private SplunkHecSinkFlusher fastRetryingFlusher(
      String url, OkHttpClient httpClient, int batchSize, JobContext jobContext) {
    return new SplunkHecSinkFlusher(
        url,
        "abcd-1234",
        httpClient,
        batchSize,
        SplunkHecSinkDto.DEFAULT_FLUSH_INTERVAL_MILLIS,
        dlqWriter,
        jobContext,
        "splunkNode",
        sinkOutputCounter,
        outputSizeCounter,
        sinkErrorCounter) {
      @Override
      protected long retryDelayMillis(int attempt) {
        return 1;
      }
    };
  }

  private SplunkHecSinkFlusher flusher(int batchSize, JobContext jobContext) {
    return new SplunkHecSinkFlusher(
        hec.url(),
        "abcd-1234",
        SplunkHecSinkCommand.buildHttpClient(true),
        batchSize,
        SplunkHecSinkDto.DEFAULT_FLUSH_INTERVAL_MILLIS,
        dlqWriter,
        jobContext,
        "splunkNode",
        sinkOutputCounter,
        outputSizeCounter,
        sinkErrorCounter);
  }

  private static SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events(
      String... names) {
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    for (String name : names) {
      RecordFleakData raw = new RecordFleakData(Map.of("msg", new StringPrimitiveFleakData(name)));
      String line = "{\"event\":{\"msg\":\"" + name + "\"}}\n";
      events.add(raw, new SplunkHecOutboundEvent(line.getBytes(StandardCharsets.UTF_8)));
    }
    return events;
  }

  private static SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> numbered(int n) {
    return events(
        java.util.stream.IntStream.range(0, n).mapToObj(i -> "e" + i).toArray(String[]::new));
  }

  private static boolean contains(List<String> lines, String name) {
    return lines.stream().anyMatch(l -> l.contains("\"" + name + "\""));
  }

  private static String failedMsg(SimpleSinkCommand.FlushResult result, int index) {
    return result.errorOutputList().get(index).errorMessage();
  }

  @Test
  void boundedAcceptedThenDisconnectedDoesNotRetryOrRecoverIndividualRecords() throws Exception {
    hec = FakeHec.replying(lines -> Reply.NO_RESPONSE);
    var hooks = boundedHooks();
    try (var sink = flusher(100, JobContext.builder().executionHooks(hooks).build())) {
      assertThrows(IOException.class, () -> sink.flushBounded(events("a", "b"), Map.of(), hooks));
      sink.abort();
    }
    assertEquals(List.of(2), hec.requestSizes());
    assertTrue(dlqWriter.deadLetters.isEmpty());
  }

  @Test
  void boundedRequestTheFirstAddressReceived_isNotResentToTheNextAddress() throws Exception {
    hec = FakeHec.replying(lines -> Reply.ok());
    try (FakeHec ipv6Hec =
        FakeHec.replying(new InetSocketAddress("::1", hec.port()), lines -> Reply.NO_RESPONSE)) {
      var hooks = boundedHooks();
      try (var sink =
          fastRetryingFlusher(
              hec.url(TestHostsResolverProvider.IPV6_FIRST_HOST),
              SplunkHecSinkCommand.buildHttpClient(true),
              100,
              JobContext.builder().executionHooks(hooks).build())) {
        assertThrows(IOException.class, () -> sink.flushBounded(events("a", "b"), Map.of(), hooks));
        sink.abort();
      }

      assertEquals(
          List.of(List.of(2), List.of()), List.of(ipv6Hec.requestSizes(), hec.requestSizes()));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void requestTimeout_isRetriedLikeOtherIoFailures(boolean stallAfterHeaders) throws Exception {
    hec = stallingHec(stallAfterHeaders, Duration.ofSeconds(2));
    OkHttpClient timingOutClient =
        SplunkHecSinkCommand.buildHttpClient(true)
            .newBuilder()
            .callTimeout(Duration.ofMillis(200))
            .build();

    SimpleSinkCommand.FlushResult result =
        fastRetryingFlusher(hec.url(), timingOutClient, 2, null).flush(events("a", "b"), Map.of());

    String reason = "Splunk HEC request timed out";
    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0,
            0,
            List.of(
                ErrorOutput.undelivered(
                    new RecordFleakData(Map.of("msg", new StringPrimitiveFleakData("a"))), reason),
                ErrorOutput.undelivered(
                    new RecordFleakData(Map.of("msg", new StringPrimitiveFleakData("b"))),
                    reason))),
        result);
    assertEquals(3, hec.requests().size());
  }

  @Test
  void interruptWhileTheResponseBodyStalls_endsTheFlushPromptly() throws Exception {
    hec = stallingHec(true, Duration.ofSeconds(10));
    SplunkHecSinkFlusher flusher = flusher(2);
    Thread worker =
        new Thread(
            () -> {
              try {
                flusher.flush(events("a", "b"), Map.of());
              } catch (Exception e) {
                fail(e);
              }
            });
    worker.start();
    assertTrue(hec.firstRequest().await(5, TimeUnit.SECONDS));
    Thread.sleep(200);

    worker.interrupt();
    worker.join(2_000);

    assertFalse(worker.isAlive());
  }

  /** Answers every request after {@code stall}, either before any header or halfway through. */
  private static FakeHec stallingHec(boolean stallAfterHeaders, Duration stall) throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.setExecutor(Executors.newCachedThreadPool());
    List<List<String>> requests = Collections.synchronizedList(new ArrayList<>());
    CountDownLatch firstRequest = new CountDownLatch(1);
    server.createContext(
        "/services/collector/event",
        exchange -> {
          exchange.getRequestBody().readAllBytes();
          requests.add(List.of());
          firstRequest.countDown();
          byte[] body = SUCCESS.getBytes(StandardCharsets.UTF_8);
          try (OutputStream out = exchange.getResponseBody()) {
            if (stallAfterHeaders) {
              exchange.sendResponseHeaders(200, body.length);
              out.write(body, 0, 1);
              out.flush();
            }
            Thread.sleep(stall.toMillis());
            if (!stallAfterHeaders) {
              exchange.sendResponseHeaders(200, body.length);
              out.write(body, 0, 1);
            }
            out.write(body, 1, body.length - 1);
          } catch (InterruptedException | IOException e) {
            Thread.currentThread().interrupt();
          }
          exchange.close();
        });
    server.start();
    return new FakeHec(server, requests, firstRequest);
  }

  @Test
  void boundedServerErrorDoesNotEnterNormalRetryLoop() throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(503, 9, "unavailable"));
    var hooks = boundedHooks();
    try (var sink = flusher(100, JobContext.builder().executionHooks(hooks).build())) {
      var result = sink.flushBounded(events("a", "b"), Map.of(), hooks);
      assertEquals(2L, result.effectOutcome().unknownCount());
      assertEquals(0L, result.effectOutcome().definiteFailureCount());
    }
    assertEquals(List.of(2), hec.requestSizes());
    assertTrue(dlqWriter.deadLetters.isEmpty());
  }

  @Test
  void boundedExplicitRejectionPreservesNegativeReceiptWithoutLoggingResponse() throws Exception {
    String secret = "private-hec-credential-for-regression";
    hec = FakeHec.replying(lines -> Reply.hec(403, 4, secret));
    var logger =
        (org.apache.logging.log4j.core.Logger)
            org.apache.logging.log4j.LogManager.getLogger(SplunkHecSinkFlusher.class);
    var logs = new ArrayList<org.apache.logging.log4j.core.LogEvent>();
    var appender =
        new org.apache.logging.log4j.core.appender.AbstractAppender(
            "bounded-hec",
            null,
            org.apache.logging.log4j.core.layout.PatternLayout.createDefaultLayout(),
            false,
            org.apache.logging.log4j.core.config.Property.EMPTY_ARRAY) {
          public void append(org.apache.logging.log4j.core.LogEvent event) {
            logs.add(event.toImmutable());
          }
        };
    appender.start();
    logger.addAppender(appender);
    var hooks = boundedHooks();
    try (var sink = flusher(100, JobContext.builder().executionHooks(hooks).build())) {
      var result = sink.flushBounded(events("a", "b"), Map.of(), hooks);
      var outcome = result.effectOutcome();
      assertEquals(2L, outcome.attemptedCount());
      assertEquals(2L, outcome.definiteFailureCount());
      assertEquals(0L, outcome.unknownCount());
      assertEquals(0L, outcome.acknowledgedCount());
      assertEquals(
          io.fleak.zephflow.api.execution.EffectOutcome.Delivery.FAILED, outcome.delivery());
      assertEquals(2, result.errorOutputList().size());
      assertEquals(
          "Splunk HEC request failed (HEC code 4, HTTP 403)",
          result.errorOutputList().getFirst().errorMessage());
      assertTrue(
          logs.stream()
              .noneMatch(event -> event.getMessage().getFormattedMessage().contains(secret)));
      assertTrue(logs.stream().allMatch(event -> event.getThrown() == null));
      assertEquals(List.of(2), hec.requestSizes());
      assertTrue(dlqWriter.deadLetters.isEmpty());
    } finally {
      logger.removeAppender(appender);
      appender.stop();
    }
  }

  private static io.fleak.zephflow.api.execution.ExecutionHooks boundedHooks() {
    return new io.fleak.zephflow.api.execution.ExecutionHooks(
        () -> {},
        new io.fleak.zephflow.api.execution.ExecutionHooks.Effects() {
          public long started() {
            return 1;
          }

          public void finished(long id, io.fleak.zephflow.api.execution.EffectOutcome outcome) {}
        },
        Runnable::run);
  }

  @Test
  void flush_belowBatchSize_buffersWithoutSending() throws Exception {
    hec = FakeHec.replying(lines -> Reply.ok());
    SplunkHecSinkFlusher flusher = flusher(3);

    SimpleSinkCommand.FlushResult first = flusher.flush(events("a"), Map.of());
    SimpleSinkCommand.FlushResult second = flusher.flush(events("b"), Map.of());

    assertEquals(0, first.successCount());
    assertEquals(0, second.successCount());
    assertTrue(hec.requests().isEmpty());
  }

  @Test
  void flush_reachingBatchSize_sendsOneRequestWithAllEventsInOrder() throws Exception {
    hec = FakeHec.replying(lines -> Reply.ok());
    SplunkHecSinkFlusher flusher = flusher(3);

    flusher.flush(events("a"), Map.of());
    flusher.flush(events("b"), Map.of());
    SimpleSinkCommand.FlushResult result = flusher.flush(events("c"), Map.of());

    assertEquals(3, result.successCount());
    assertTrue(result.errorOutputList().isEmpty());
    assertEquals(1, hec.requests().size());
    List<String> lines = hec.requests().getFirst();
    assertEquals(
        List.of(
            "{\"event\":{\"msg\":\"a\"}}",
            "{\"event\":{\"msg\":\"b\"}}",
            "{\"event\":{\"msg\":\"c\"}}"),
        lines);
  }

  @Test
  void flush_callLargerThanBatchSize_isSlicedIntoRequestsOfBatchSize() throws Exception {
    hec = FakeHec.replying(lines -> Reply.ok());
    SplunkHecSinkFlusher flusher = flusher(500);

    SimpleSinkCommand.FlushResult result = flusher.flush(numbered(1250), Map.of());

    assertEquals(1250, result.successCount());
    assertEquals(List.of(500, 500, 250), hec.requestSizes());
  }

  @Test
  void flush_sendsSplunkAuthHeaderAndJsonContentType() throws Exception {
    Map<String, String> seenHeaders = new HashMap<>();
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/services/collector/event",
        exchange -> {
          seenHeaders.put("Authorization", exchange.getRequestHeaders().getFirst("Authorization"));
          seenHeaders.put("Content-Type", exchange.getRequestHeaders().getFirst("Content-Type"));
          exchange.getRequestBody().readAllBytes();
          FakeHec.respond(exchange, Reply.ok());
        });
    server.start();
    hec = new FakeHec(server, new ArrayList<>(), new CountDownLatch(0));

    flusher(1).flush(events("a"), Map.of());

    assertEquals("Splunk abcd-1234", seenHeaders.get("Authorization"));
    assertEquals("application/json", seenHeaders.get("Content-Type"));
  }

  @Test
  void executeScheduledFlush_sendsPartialBufferAndReportsMetrics() throws Exception {
    hec = FakeHec.replying(lines -> Reply.ok());
    SplunkHecSinkFlusher flusher = flusher(500);
    flusher.flush(events("a", "b"), Map.of());

    flusher.executeScheduledFlush();

    assertEquals(List.of(2), hec.requestSizes());
    assertEquals(2, sinkOutputCounter.total.get());
    assertTrue(outputSizeCounter.total.get() > 0);
    assertEquals(0, sinkErrorCounter.total.get());
  }

  @Test
  void syncMode_sendsOnEveryCall() throws Exception {
    hec = FakeHec.replying(lines -> Reply.ok());
    JobContext testRun =
        JobContext.builder()
            .otherProperties(new HashMap<>(Map.of(JobContext.FLAG_TEST_MODE, true)))
            .build();
    SplunkHecSinkFlusher flusher = flusher(500, testRun);

    SimpleSinkCommand.FlushResult first = flusher.flush(events("a"), Map.of());
    SimpleSinkCommand.FlushResult second = flusher.flush(events("b"), Map.of());

    assertEquals(1, first.successCount());
    assertEquals(1, second.successCount());
    assertEquals(List.of(1, 1), hec.requestSizes());
  }

  @Test
  void close_flushesRemainder() throws Exception {
    hec = FakeHec.replying(lines -> Reply.ok());
    SplunkHecSinkFlusher flusher = flusher(500);
    flusher.flush(events("a", "b", "c"), Map.of());

    flusher.close();

    assertEquals(List.of(3), hec.requestSizes());
    assertEquals(3, sinkOutputCounter.total.get());
  }

  @Test
  void serverError_retriedThreeTimesThenFailsSlice() throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(503, 9, "Server is busy"));

    SimpleSinkCommand.FlushResult result = flusher(2).flush(events("a", "b"), Map.of());

    assertEquals(3, hec.requests().size());
    assertEquals(0, result.successCount());
    assertEquals(2, result.errorOutputList().size());
    assertEquals("Splunk HEC request failed (HEC code 9, HTTP 503)", failedMsg(result, 0));
  }

  @Test
  void tooManyRequests_isRetried() throws Exception {
    AtomicBoolean first = new AtomicBoolean(true);
    hec =
        FakeHec.replying(
            lines ->
                first.getAndSet(false)
                    ? Reply.hec(429, 26, "HEC queue is at capacity")
                    : Reply.ok());

    SimpleSinkCommand.FlushResult result = flusher(1).flush(events("a"), Map.of());

    assertEquals(2, hec.requests().size());
    assertEquals(1, result.successCount());
  }

  @Test
  void tooManyRequests_retriedThreeTimesThenFailsSlice() throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(429, 26, "HEC queue is at capacity"));

    SimpleSinkCommand.FlushResult result = flusher(2).flush(events("a", "b"), Map.of());

    assertEquals(3, hec.requests().size());
    assertEquals(0, result.successCount());
    assertEquals(2, result.errorOutputList().size());
    assertEquals("Splunk HEC request failed (HEC code 26, HTTP 429)", failedMsg(result, 0));
  }

  @Test
  void ioException_isRetried() throws Exception {
    AtomicBoolean first = new AtomicBoolean(true);
    hec = FakeHec.replying(lines -> first.getAndSet(false) ? Reply.NO_RESPONSE : Reply.ok());

    SimpleSinkCommand.FlushResult result = flusher(1).flush(events("a"), Map.of());

    assertEquals(2, hec.requests().size());
    assertEquals(1, result.successCount());
  }

  @Test
  void unauthorized_notRetriedAndFailsWholeSlice() throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(401, 2, "Token is required"));

    SimpleSinkCommand.FlushResult result = flusher(3).flush(events("a", "b", "c"), Map.of());

    assertEquals(1, hec.requests().size());
    assertEquals(3, result.errorOutputList().size());
    assertTrue(result.errorOutputList().stream().allMatch(ErrorOutput::destinationFailure));
    assertEquals("Splunk HEC request failed (HEC code 2, HTTP 401)", failedMsg(result, 0));
  }

  @Test
  void forbidden_notRetriedAndFailsWholeSlice() throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(403, 4, "Invalid token"));

    SimpleSinkCommand.FlushResult result = flusher(2).flush(events("a", "b"), Map.of());

    assertEquals(1, hec.requests().size());
    assertEquals(2, result.errorOutputList().size());
  }

  @Test
  void badRequest_notRetriedAndFailsWholeSlice() throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(400, 6, "Invalid data format"));

    SimpleSinkCommand.FlushResult result = flusher(3).flush(events("a", "b", "c"), Map.of());

    assertEquals(1, hec.requests().size());
    assertEquals(0, result.successCount());
    assertEquals(3, result.errorOutputList().size());
    assertTrue(result.errorOutputList().stream().noneMatch(ErrorOutput::destinationFailure));
    assertEquals("Splunk HEC request failed (HEC code 6, HTTP 400)", failedMsg(result, 0));
  }

  @Test
  void aNonJsonResponseQuotesNoneOfItsBody() throws Exception {
    hec =
        FakeHec.replying(
            lines ->
                new Reply(400, "<html>Bad request at proxy.collector.internal.example</html>"));

    SimpleSinkCommand.FlushResult result = flusher(2).flush(events("a", "b"), Map.of());

    assertEquals(1, hec.requests().size());
    assertEquals(2, result.errorOutputList().size());
    assertEquals("Splunk HEC request failed (HTTP 400)", failedMsg(result, 0));
  }

  @Test
  void aConnectionThatDropsNamesNoUrl() throws Exception {
    hec = FakeHec.replying(lines -> Reply.NO_RESPONSE);

    SimpleSinkCommand.FlushResult result = fastRetryingFlusher(1).flush(events("a"), Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0,
            0,
            List.of(
                ErrorOutput.undelivered(
                    new RecordFleakData(Map.of("msg", new StringPrimitiveFleakData("a"))),
                    "Splunk HEC request failed"))),
        result);
  }

  @Test
  void failedSlice_doesNotAffectOtherSlices() throws Exception {
    hec =
        FakeHec.replying(
            lines -> contains(lines, "bad") ? Reply.hec(401, 2, "Token is required") : Reply.ok());

    SimpleSinkCommand.FlushResult result = flusher(2).flush(events("a", "b", "c", "bad"), Map.of());

    assertEquals(List.of(2, 2), hec.requestSizes());
    assertEquals(2, result.successCount());
    assertEquals(2, result.errorOutputList().size());
  }

  @Test
  void ioFailureOnOneSlice_isContained_inBand() throws Exception {
    hec = FakeHec.replying(lines -> contains(lines, "bad") ? Reply.NO_RESPONSE : Reply.ok());

    SimpleSinkCommand.FlushResult result = flusher(2).flush(events("a", "b", "c", "bad"), Map.of());

    assertEquals(List.of(2, 2, 2, 2), hec.requestSizes());
    assertEquals(2, result.successCount());
    assertEquals(2, result.errorOutputList().size());
  }

  @Test
  void ioFailure_timer_countsFailedSliceWithoutDeadLettering() throws Exception {
    hec = FakeHec.replying(lines -> Reply.NO_RESPONSE);
    SplunkHecSinkFlusher flusher = flusher(3);
    flusher.flush(events("c", "bad"), Map.of());

    flusher.executeScheduledFlush();

    assertEquals(List.of(2, 2, 2), hec.requestSizes());
    assertEquals(0, sinkOutputCounter.total.get());
    assertEquals(2, sinkErrorCounter.total.get());
    assertTrue(dlqWriter.deadLetters.isEmpty());
  }

  @Test
  void timerFailure_countsEachFailedRecordWithoutDeadLettering() throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(401, 2, "Token is required"));
    SplunkHecSinkFlusher flusher = flusher(500);
    flusher.flush(events("a", "b"), Map.of());

    flusher.executeScheduledFlush();

    assertTrue(dlqWriter.deadLetters.isEmpty());
    assertEquals(2, sinkErrorCounter.total.get());
    assertEquals(0, sinkOutputCounter.total.get());
  }

  @Test
  void interruptedThread_sendsNothing() throws Exception {
    hec = FakeHec.replying(lines -> Reply.ok());
    SplunkHecSinkFlusher flusher = flusher(1);

    Thread.currentThread().interrupt();
    SimpleSinkCommand.FlushResult result = flusher.flush(events("a"), Map.of());
    boolean stillInterrupted = Thread.interrupted();

    assertTrue(stillInterrupted);
    assertTrue(hec.requests().isEmpty());
    assertEquals(1, result.errorOutputList().size());
  }

  @Test
  void interruptDuringBackoff_stopsRetryingAndKeepsFlag() throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(503, 9, "Server is busy"));
    SplunkHecSinkFlusher flusher = flusher(1);
    List<SimpleSinkCommand.FlushResult> results = Collections.synchronizedList(new ArrayList<>());
    AtomicBoolean interruptedAfter = new AtomicBoolean();
    Thread worker =
        new Thread(
            () -> {
              try {
                results.add(flusher.flush(events("a"), Map.of()));
              } catch (Exception e) {
                fail(e);
              }
              interruptedAfter.set(Thread.currentThread().isInterrupted());
            });

    worker.start();
    assertTrue(hec.firstRequest().await(10, TimeUnit.SECONDS));
    Thread.sleep(200);
    worker.interrupt();
    worker.join(10_000);

    assertFalse(worker.isAlive());
    assertEquals(1, hec.requests().size());
    assertTrue(interruptedAfter.get());
    assertEquals(1, results.getFirst().errorOutputList().size());
  }

  private final RecordingCounter buffered = new RecordingCounter();
  private final RecordingCounter replayed = new RecordingCounter();
  private final RecordingCounter dropped = new RecordingCounter();
  private final RecordingCounter preprocessErrors = new RecordingCounter();

  private record Counts(
      long buffered, long replayed, long dropped, long sinkOutput, long sinkError) {}

  private Counts counts() {
    return new Counts(
        buffered.total.get(),
        replayed.total.get(),
        dropped.total.get(),
        sinkOutputCounter.total.get(),
        sinkErrorCounter.total.get());
  }

  private ChronicleStoreForward enableStore(SplunkHecSinkFlusher flusher) {
    HecDestinationFailureClassifier classifier = new HecDestinationFailureClassifier();
    store =
        new ChronicleStoreForward(
            new ChronicleStoreForward.Config(storeDir, 1 << 20, 20, 2, "splunkNode"),
            classifier::isDestinationFailure,
            buffered,
            replayed,
            dropped);
    flusher.enableStoreForward(store, classifier);
    return store;
  }

  private void startReplay(SplunkHecSinkFlusher flusher) {
    store.start(
        flusher.replayTarget(
            new SplunkHecSinkMessageProcessor(null, null, null),
            sinkOutputCounter,
            outputSizeCounter,
            sinkErrorCounter,
            preprocessErrors));
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        fail("condition not met within 10s");
      }
      Thread.sleep(10);
    }
  }

  private static List<ErrorOutput> errors(
      SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events, String message) {
    return events.rawAndPreparedList().stream()
        .map(pair -> new ErrorOutput(pair.getLeft(), message))
        .toList();
  }

  @Test
  void forbidden_withStore_storesBatchAndReplayDeliversItOnceHecAccepts() throws Exception {
    AtomicReference<Reply> reply = new AtomicReference<>(Reply.hec(403, 4, "Invalid token"));
    hec = FakeHec.replying(lines -> reply.get());
    SplunkHecSinkFlusher flusher = flusher(2);
    enableStore(flusher);
    startReplay(flusher);

    SimpleSinkCommand.FlushResult result = flusher.flush(events("a", "b"), Map.of());

    assertEquals(new SimpleSinkCommand.FlushResult(0, 0, List.of()), result);
    assertTrue(store.isBuffering());
    reply.set(Reply.ok());
    await(() -> !store.isBuffering());
    assertEquals(new Counts(2, 2, 0, 2, 0), counts());
    assertEquals(
        List.of("{\"event\":{\"msg\":\"a\"}}", "{\"event\":{\"msg\":\"b\"}}"),
        hec.requests().getLast());
  }

  @Test
  void forbidden_withStore_storesBatchAndCountsTheFailedAttempt() throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(403, 4, "Invalid token"));
    SplunkHecSinkFlusher flusher = flusher(2);
    RecordingCounter writeFailures = new RecordingCounter();
    flusher.countWriteFailuresOn(writeFailures);
    enableStore(flusher);

    SimpleSinkCommand.FlushResult result = flusher.flush(events("a", "b"), Map.of());

    assertEquals(new SimpleSinkCommand.FlushResult(0, 0, List.of()), result);
    assertTrue(store.isBuffering());
    assertEquals(1, hec.requests().size());
    assertEquals(1, writeFailures.total.get());
  }

  @Test
  void timerFlush_destinationFailure_withStore_storesInsteadOfCountingLost() throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(401, 2, "Token is required"));
    SplunkHecSinkFlusher flusher = flusher(500);
    enableStore(flusher);
    flusher.flush(events("a", "b"), Map.of());

    flusher.executeScheduledFlush();

    assertTrue(store.isBuffering());
    assertEquals(new Counts(2, 0, 0, 0, 0), counts());
  }

  @Test
  void destinationFailureOnFirstSlice_storesLaterSlicesWithoutSending() throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(403, 4, "Invalid token"));
    SplunkHecSinkFlusher flusher = flusher(2);
    enableStore(flusher);

    SimpleSinkCommand.FlushResult result = flusher.flush(events("a", "b", "c", "d"), Map.of());

    assertEquals(new SimpleSinkCommand.FlushResult(0, 0, List.of()), result);
    assertEquals(List.of(2), hec.requestSizes());
    assertEquals(new Counts(4, 0, 0, 0, 0), counts());
  }

  @Test
  void recordProblem_withStore_isFailedAndNotStored() throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(400, 6, "Invalid data format"));
    SplunkHecSinkFlusher flusher = flusher(2);
    enableStore(flusher);
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events = events("a", "b");

    SimpleSinkCommand.FlushResult result = flusher.flush(events, Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0, 0, errors(events, "Splunk HEC request failed (HEC code 6, HTTP 400)")),
        result);
    assertFalse(store.isBuffering());
    assertEquals(new Counts(0, 0, 0, 0, 0), counts());
  }

  private static Reply incorrectIndex(Integer invalidEvent) {
    String eventNumber = invalidEvent == null ? "" : ",\"invalid-event-number\":" + invalidEvent;
    return new Reply(400, "{\"text\":\"Incorrect index\",\"code\":7" + eventNumber + "}");
  }

  private static SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> withIndexes(
      String... indexes) {
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    for (int i = 0; i < indexes.length; i++) {
      Map<String, FleakData> payload = new HashMap<>();
      payload.put("msg", new StringPrimitiveFleakData("e" + i));
      if (indexes[i] != null) {
        payload.put(FIELD_NAME_INDEX, new StringPrimitiveFleakData(indexes[i]));
      }
      String line = "{\"event\":{\"msg\":\"e" + i + "\"}}\n";
      events.add(
          new RecordFleakData(payload),
          new SplunkHecOutboundEvent(line.getBytes(StandardCharsets.UTF_8)));
    }
    return events;
  }

  @Test
  void refusedRecordIndex_withStore_isFailedAndNotStored() throws Exception {
    hec = FakeHec.replying(lines -> incorrectIndex(2));
    SplunkHecSinkFlusher flusher = flusher(2);
    enableStore(flusher);
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events =
        withIndexes(null, "mian");

    SimpleSinkCommand.FlushResult result = flusher.flush(events, Map.of());

    assertEquals(1, result.successCount());
    assertEquals(
        List.of(
            new ErrorOutput(
                events.rawAndPreparedList().get(1).getLeft(),
                "Splunk HEC request failed (HEC code 7, HTTP 400)")),
        result.errorOutputList());
    assertFalse(store.isBuffering());
    assertEquals(new Counts(0, 0, 0, 0, 0), counts());
  }

  @Test
  void refusedConfiguredIndex_withStore_isStored() throws Exception {
    hec = FakeHec.replying(lines -> incorrectIndex(1));
    SplunkHecSinkFlusher flusher = flusher(2);
    enableStore(flusher);

    SimpleSinkCommand.FlushResult result = flusher.flush(withIndexes(null, "main"), Map.of());

    assertEquals(new SimpleSinkCommand.FlushResult(0, 0, List.of()), result);
    assertTrue(store.isBuffering());
    assertEquals(new Counts(2, 0, 0, 0, 0), counts());
  }

  @Test
  void refusedIndexWithoutEventNumber_isRecordProblemWhenAnyRecordSetsIndex() throws Exception {
    hec = FakeHec.replying(lines -> incorrectIndex(null));
    SplunkHecSinkFlusher flusher = flusher(2);
    enableStore(flusher);
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events =
        withIndexes(null, "mian");

    SimpleSinkCommand.FlushResult result = flusher.flush(events, Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0, 0, errors(events, "Splunk HEC request failed (HEC code 7, HTTP 400)")),
        result);
    assertFalse(store.isBuffering());
  }

  @Test
  void refusedRecordIndexOnReplay_isDroppedFromTheStore() throws Exception {
    hec = FakeHec.replying(lines -> incorrectIndex(1));
    SplunkHecSinkFlusher flusher = flusher(2);
    enableStore(flusher);
    startReplay(flusher);

    store.offer(
        withIndexes("mian", "mian").rawAndPreparedList().stream()
            .map(pair -> pair.getLeft())
            .toList());

    await(() -> !store.isBuffering());
    assertEquals(new Counts(2, 2, 0, 0, 2), counts());
    assertEquals(List.of(2, 1), hec.requestSizes());
  }

  @Test
  void recordProblemOnReplay_isCountedAsSinkErrorNotDropped() throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(400, 6, "Invalid data format"));
    SplunkHecSinkFlusher flusher = flusher(2);
    enableStore(flusher);
    startReplay(flusher);

    store.offer(
        events("a", "b").rawAndPreparedList().stream().map(pair -> pair.getLeft()).toList());

    await(() -> !store.isBuffering());
    assertEquals(new Counts(2, 2, 0, 0, 2), counts());
    assertEquals(List.of(2), hec.requestSizes());
  }

  @Test
  void connectionFailure_withNoopStore_isRetriedUntilTheHecIsBack() throws Exception {
    AtomicInteger refused = new AtomicInteger(6);
    hec = FakeHec.replying(lines -> refused.getAndDecrement() > 0 ? Reply.NO_RESPONSE : Reply.ok());
    SplunkHecSinkFlusher flusher = fastRetryingFlusher(2);
    flusher.enableStoreForward(SinkStoreForward.noop(), new HecDestinationFailureClassifier());

    SimpleSinkCommand.FlushResult result = flusher.flush(events("a", "b"), Map.of());

    assertEquals(7, hec.requests().size());
    assertEquals(
        new SimpleSinkCommand.FlushResult(2, 0, List.of()).successCount(), result.successCount());
    assertTrue(result.errorOutputList().isEmpty());
  }

  @Test
  void serverError_withNoopStore_timerFlushIsRetriedUntilItClears() throws Exception {
    AtomicInteger busy = new AtomicInteger(5);
    hec =
        FakeHec.replying(
            lines -> busy.getAndDecrement() > 0 ? Reply.hec(503, 9, "Server is busy") : Reply.ok());
    SplunkHecSinkFlusher flusher = fastRetryingFlusher(10);
    flusher.enableStoreForward(SinkStoreForward.noop(), new HecDestinationFailureClassifier());
    flusher.flush(events("a", "b"), Map.of());

    flusher.executeScheduledFlush();

    assertEquals(List.of(2, 2, 2, 2, 2, 2), hec.requestSizes());
    assertEquals(2, sinkOutputCounter.total.get());
    assertEquals(0, sinkErrorCounter.total.get());
    assertTrue(dlqWriter.deadLetters.isEmpty());
  }

  @Test
  void forbidden_withNoopStore_failsBatchAsToday() throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(403, 4, "Invalid token"));
    SplunkHecSinkFlusher flusher = flusher(2);
    flusher.enableStoreForward(SinkStoreForward.noop(), new HecDestinationFailureClassifier());
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events = events("a", "b");

    SimpleSinkCommand.FlushResult result = flusher.flush(events, Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0,
            0,
            events.rawAndPreparedList().stream()
                .map(
                    event ->
                        ErrorOutput.undelivered(
                            event.getLeft(), "Splunk HEC request failed (HEC code 4, HTTP 403)"))
                .toList()),
        result);
  }

  @ParameterizedTest
  @ValueSource(ints = {401, 403, 404, 405, 408, 415})
  void otherClientErrors_withNoopStore_areGivenUpAfterOneRequest(int status) throws Exception {
    hec = FakeHec.replying(lines -> new Reply(status, "refused"));
    SplunkHecSinkFlusher flusher = fastRetryingFlusher(2);
    flusher.enableStoreForward(SinkStoreForward.noop(), new HecDestinationFailureClassifier());

    SimpleSinkCommand.FlushResult result = flusher.flush(events("a", "b"), Map.of());

    assertEquals(2, result.errorOutputList().size());
    assertEquals(List.of(2), hec.requestSizes());
  }

  @Test
  void notFound_withStore_isStored() throws Exception {
    hec = FakeHec.replying(lines -> new Reply(404, "not found"));
    SplunkHecSinkFlusher flusher = flusher(2);
    enableStore(flusher);

    SimpleSinkCommand.FlushResult result = flusher.flush(events("a", "b"), Map.of());

    assertTrue(result.errorOutputList().isEmpty());
    assertTrue(store.isBuffering());
  }

  @Test
  void flushNow_throwsOnDestinationFailureAndFailsRecordProblems() throws Exception {
    AtomicReference<Reply> reply = new AtomicReference<>(Reply.hec(403, 4, "Invalid token"));
    hec = FakeHec.replying(lines -> reply.get());
    SplunkHecSinkFlusher flusher = flusher(2);
    flusher.enableStoreForward(SinkStoreForward.noop(), new HecDestinationFailureClassifier());
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events = events("a", "b");

    SplunkHecSinkFlusher.HecResponseException thrown =
        assertThrows(
            SplunkHecSinkFlusher.HecResponseException.class,
            () -> flusher.flushNow(events, Map.of()));
    reply.set(Reply.hec(400, 6, "Invalid data format"));
    SimpleSinkCommand.FlushResult result = flusher.flushNow(events, Map.of());

    assertEquals(403, thrown.getStatus());
    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0, 0, errors(events, "Splunk HEC request failed (HEC code 6, HTTP 400)")),
        result);
  }

  private static Reply refusingEventNamed(List<String> lines, String name, int code, int base) {
    for (int i = 0; i < lines.size(); i++) {
      if (lines.get(i).contains("\"" + name + "\"")) {
        return new Reply(
            400,
            "{\"text\":\"refused\",\"code\":"
                + code
                + ",\"invalid-event-number\":"
                + (i + base)
                + "}");
      }
    }
    return Reply.ok();
  }

  @Test
  void tooLargeRequest_isSplitUntilHecAcceptsEveryRecord() throws Exception {
    hec =
        FakeHec.replying(
            lines -> lines.size() > 2 ? Reply.hec(413, 27, "Content too large") : Reply.ok());

    SimpleSinkCommand.FlushResult result =
        flusher(5).flush(events("a", "b", "c", "d", "e"), Map.of());

    assertEquals(5, result.successCount());
    assertEquals(List.of(), result.errorOutputList());
    assertEquals(List.of(5, 2, 3, 1, 2), hec.requestSizes());
  }

  @Test
  void tooLargeSingleEvent_failsAloneAndTheOthersAreDelivered() throws Exception {
    hec =
        FakeHec.replying(
            lines -> contains(lines, "big") ? Reply.hec(413, 27, "Content too large") : Reply.ok());
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events = events("a", "big", "c");

    SimpleSinkCommand.FlushResult result = flusher(3).flush(events, Map.of());

    assertEquals(2, result.successCount());
    assertEquals(1, result.errorOutputList().size());
    assertEquals(
        events.rawAndPreparedList().get(1).getLeft(),
        result.errorOutputList().getFirst().inputEvent());
  }

  @ParameterizedTest
  @ValueSource(ints = {6, 12, 13, 15})
  void refusedEventCountingFromZero_failsAloneAndOnlyTheLaterEventsAreResent(int code)
      throws Exception {
    hec = FakeHec.replying(lines -> refusingEventNamed(lines, "bad", code, 0));
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events =
        events("a", "b", "bad", "d");

    SimpleSinkCommand.FlushResult result = flusher(4).flush(events, Map.of());

    assertEquals(3, result.successCount());
    assertEquals(1, result.errorOutputList().size());
    assertEquals(
        events.rawAndPreparedList().get(2).getLeft(),
        result.errorOutputList().getFirst().inputEvent());
    assertEquals(List.of(4, 1), hec.requestSizes());
    assertTrue(contains(hec.requests().get(1), "d"));
  }

  @Test
  void refusedRecordIndex_countsFromOne_failsAloneAndTheLaterEventsAreResent() throws Exception {
    hec = FakeHec.replying(lines -> refusingEventNamed(lines, "e1", 7, 1));
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events =
        withIndexes(null, "mian", null);

    SimpleSinkCommand.FlushResult result = flusher(3).flush(events, Map.of());

    assertEquals(2, result.successCount());
    assertEquals(1, result.errorOutputList().size());
    assertEquals(
        events.rawAndPreparedList().get(1).getLeft(),
        result.errorOutputList().getFirst().inputEvent());
    assertEquals(List.of(3, 1), hec.requestSizes());
  }

  @Test
  void refusedConfiguredIndexMidBatch_withStore_storesFromTheRefusedEventOnly() throws Exception {
    hec = FakeHec.replying(lines -> refusingEventNamed(lines, "e1", 7, 1));
    SplunkHecSinkFlusher flusher = flusher(3);
    enableStore(flusher);

    SimpleSinkCommand.FlushResult result = flusher.flush(withIndexes("main", null, null), Map.of());

    assertEquals(1, result.successCount());
    assertEquals(List.of(), result.errorOutputList());
    assertTrue(store.isBuffering());
    assertEquals(new Counts(2, 0, 0, 0, 0), counts());
    assertEquals(List.of(3), hec.requestSizes());
  }

  @Test
  void everyRequestCarriesTheSinksOneRequestChannel() throws Exception {
    List<String> channels = Collections.synchronizedList(new ArrayList<>());
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/services/collector/event",
        exchange -> {
          channels.add(exchange.getRequestHeaders().getFirst("X-Splunk-Request-Channel"));
          exchange.getRequestBody().readAllBytes();
          FakeHec.respond(exchange, Reply.ok());
        });
    server.start();
    hec = new FakeHec(server, new ArrayList<>(), new CountDownLatch(0));
    SplunkHecSinkFlusher flusher = flusher(1);

    flusher.flush(events("a", "b"), Map.of());

    assertEquals(2, channels.size());
    assertEquals(channels.get(0), channels.get(1));
    assertEquals(channels.get(0), java.util.UUID.fromString(channels.get(0)).toString());
  }

  @Test
  void hecDownAfterPartOfASplitWasDelivered_withStore_storesOnlyWhatWasNotSent() throws Exception {
    AtomicInteger request = new AtomicInteger();
    hec =
        FakeHec.replying(
            lines ->
                switch (request.incrementAndGet()) {
                  case 1 -> Reply.hec(413, 27, "Content too large");
                  case 2 -> Reply.ok();
                  default -> Reply.hec(503, 9, "Server is busy");
                });
    SplunkHecSinkFlusher flusher = fastRetryingFlusher(4);
    enableStore(flusher);

    SimpleSinkCommand.FlushResult result = flusher.flush(events("a", "b", "c", "d"), Map.of());

    assertEquals(2, result.successCount());
    assertEquals(List.of(), result.errorOutputList());
    assertTrue(store.isBuffering());
    assertEquals(new Counts(2, 0, 0, 0, 0), counts());
  }

  @Test
  void unnumberedRefusalAfterPartOfASplitWasDelivered_failsOnlyWhatWasNotSent() throws Exception {
    hec =
        FakeHec.replying(
            lines ->
                lines.size() > 2
                    ? Reply.hec(413, 27, "Content too large")
                    : contains(lines, "c") ? Reply.hec(400, 6, "Invalid data format") : Reply.ok());
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events =
        events("a", "b", "c", "d");

    SimpleSinkCommand.FlushResult result = flusher(4).flush(events, Map.of());

    assertEquals(2, result.successCount());
    assertEquals(
        events.rawAndPreparedList().subList(2, 4).stream().map(Pair::getLeft).toList(),
        result.errorOutputList().stream().map(ErrorOutput::inputEvent).toList());
  }

  @Test
  void busyHecWhileResendingTheRest_retriesOnlyTheRest() throws Exception {
    AtomicInteger request = new AtomicInteger();
    hec =
        FakeHec.replying(
            lines ->
                switch (request.incrementAndGet()) {
                  case 1 -> refusingEventNamed(lines, "b", 6, 0);
                  case 2 -> Reply.hec(503, 9, "Server is busy");
                  default -> Reply.ok();
                });

    SimpleSinkCommand.FlushResult result =
        fastRetryingFlusher(3).flush(events("a", "b", "c"), Map.of());

    assertEquals(2, result.successCount());
    assertEquals(1, result.errorOutputList().size());
    assertEquals(List.of(3, 1, 1), hec.requestSizes());
  }

  @Test
  void boundedRefusedEvent_countsTheOthersAcknowledged() throws Exception {
    hec = FakeHec.replying(lines -> refusingEventNamed(lines, "b", 6, 0));
    var hooks = boundedHooks();
    try (var sink = flusher(100, JobContext.builder().executionHooks(hooks).build())) {
      var result = sink.flushBounded(events("a", "b", "c"), Map.of(), hooks);
      var outcome = result.effectOutcome();
      assertEquals(3L, outcome.attemptedCount());
      assertEquals(2L, outcome.acknowledgedCount());
      assertEquals(1L, outcome.definiteFailureCount());
      assertEquals(0L, outcome.unknownCount());
      assertEquals(1, result.errorOutputList().size());
      sink.abort();
    }
    assertEquals(List.of(3, 1), hec.requestSizes());
  }

  @Test
  void boundedHecDownAfterARefusedEvent_countsTheUnsentRestUnknown() throws Exception {
    AtomicInteger request = new AtomicInteger();
    hec =
        FakeHec.replying(
            lines ->
                request.incrementAndGet() == 1
                    ? refusingEventNamed(lines, "b", 6, 0)
                    : Reply.hec(503, 9, "Server is busy"));
    var hooks = boundedHooks();
    try (var sink = flusher(100, JobContext.builder().executionHooks(hooks).build())) {
      var result = sink.flushBounded(events("a", "b", "c", "d"), Map.of(), hooks);
      var outcome = result.effectOutcome();
      assertEquals(1L, outcome.acknowledgedCount());
      assertEquals(1L, outcome.definiteFailureCount());
      assertEquals(2L, outcome.unknownCount());
      assertEquals(3, result.errorOutputList().size());
      sink.abort();
    }
  }

  @Test
  void hecDownAfterPartOfASplitOnReplay_keepsTheChunkStoredAndResendsIt() throws Exception {
    AtomicInteger busyLeft = new AtomicInteger(3);
    hec =
        FakeHec.replying(
            lines ->
                lines.size() > 1
                    ? Reply.hec(413, 27, "Content too large")
                    : contains(lines, "b") && busyLeft.getAndDecrement() > 0
                        ? Reply.hec(503, 9, "Server is busy")
                        : Reply.ok());
    SplunkHecSinkFlusher flusher = fastRetryingFlusher(2);
    enableStore(flusher);
    startReplay(flusher);

    store.offer(
        events("a", "b").rawAndPreparedList().stream().map(pair -> pair.getLeft()).toList());

    await(() -> !store.isBuffering());
    assertEquals(0, counts().dropped());
    assertEquals(0, counts().sinkError());
    // the store has no partial acknowledgment, so the delivered "a" is sent again
    assertEquals(
        2,
        hec.requests().stream()
            .filter(lines -> lines.equals(List.of(hec.requests().get(1).getFirst())))
            .count());
  }

  @Test
  void numberedRefusalWithAnUnsplittableCode_failsTheWholeRequest() throws Exception {
    hec =
        FakeHec.replying(
            lines ->
                new Reply(400, "{\"text\":\"No data\",\"code\":5,\"invalid-event-number\":1}"));

    SimpleSinkCommand.FlushResult result = flusher(3).flush(events("a", "b", "c"), Map.of());

    assertEquals(0, result.successCount());
    assertEquals(3, result.errorOutputList().size());
    assertEquals(List.of(3), hec.requestSizes());
  }

  @Test
  void boundedConnectionLostAfterPartOfASplit_countsOnlyTheLostRequestUnknown() throws Exception {
    hec =
        FakeHec.replying(
            lines ->
                lines.size() > 1
                    ? Reply.hec(413, 27, "Content too large")
                    : contains(lines, "a") ? Reply.ok() : Reply.NO_RESPONSE);
    var hooks = boundedHooks();
    try (var sink = flusher(100, JobContext.builder().executionHooks(hooks).build())) {
      var result = sink.flushBounded(events("a", "b", "c"), Map.of(), hooks);
      var outcome = result.effectOutcome();
      assertEquals(2L, outcome.attemptedCount());
      assertEquals(1L, outcome.acknowledgedCount());
      assertEquals(0L, outcome.definiteFailureCount());
      assertEquals(1L, outcome.unknownCount());
      assertEquals(1L, outcome.notAttemptedCount());
      assertEquals(1, result.successCount());
      sink.abort();
    }
  }

  @Test
  void connectionLostAfterPartOfASplit_withStore_storesOnlyWhatWasNotSent() throws Exception {
    hec =
        FakeHec.replying(
            lines ->
                lines.size() > 1
                    ? Reply.hec(413, 27, "Content too large")
                    : contains(lines, "a") ? Reply.ok() : Reply.NO_RESPONSE);
    SplunkHecSinkFlusher flusher = fastRetryingFlusher(2);
    enableStore(flusher);

    SimpleSinkCommand.FlushResult result = flusher.flush(events("a", "b"), Map.of());

    assertEquals(1, result.successCount());
    assertTrue(store.isBuffering());
    assertEquals(new Counts(1, 0, 0, 0, 0), counts());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{\"text\":\"Invalid data format\",\"code\":6,\"invalid-event-number\":9}",
        "{\"text\":\"Incorrect index\",\"code\":7,\"invalid-event-number\":0}"
      })
  void refusedEventNumberOutsideTheRequest_failsTheWholeRequest(String body) throws Exception {
    hec = FakeHec.replying(lines -> new Reply(400, body));

    SimpleSinkCommand.FlushResult result = flusher(2).flush(events("a", "b"), Map.of());

    assertEquals(0, result.successCount());
    assertEquals(2, result.errorOutputList().size());
    assertEquals(List.of(2), hec.requestSizes());
  }

  @Test
  void partialDelivery_isDescribedAndClassifiedByItsCause() throws Exception {
    hec = FakeHec.replying(lines -> Reply.ok());
    var cause = SplunkHecSinkFlusher.HecResponseException.fromResponse(400, "{\"code\":6}");
    var partial =
        new SplunkHecSinkFlusher.PartialDeliveryException(
            new SimpleSinkCommand.FlushResult(1, 1, List.of()), List.of(), cause);

    assertEquals(flusher(2).describeFailure(cause), flusher(2).describeFailure(partial));
    assertFalse(new HecDestinationFailureClassifier().isDestinationFailure(partial));
  }

  @Test
  void refusedConfiguredIndexMidBatch_withoutStore_failsThatEventAndResendsTheRest()
      throws Exception {
    hec = FakeHec.replying(lines -> refusingEventNamed(lines, "e1", 7, 1));
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events =
        withIndexes(null, null, "main");

    SimpleSinkCommand.FlushResult result = flusher(3).flush(events, Map.of());

    assertEquals(2, result.successCount());
    assertEquals(
        List.of(events.rawAndPreparedList().get(1).getLeft()),
        result.errorOutputList().stream().map(ErrorOutput::inputEvent).toList());
    assertEquals(List.of(3, 1), hec.requestSizes());
  }

  @Test
  void unnumberedRefusalOfOneHalfOfASplit_stillSendsTheOtherHalf() throws Exception {
    hec =
        FakeHec.replying(
            lines ->
                lines.size() > 2
                    ? Reply.hec(413, 27, "Content too large")
                    : contains(lines, "a") ? Reply.hec(400, 5, "No data") : Reply.ok());
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events =
        events("a", "b", "c", "d");

    SimpleSinkCommand.FlushResult result = flusher(4).flush(events, Map.of());

    assertEquals(2, result.successCount());
    assertEquals(
        events.rawAndPreparedList().subList(0, 2).stream().map(Pair::getLeft).toList(),
        result.errorOutputList().stream().map(ErrorOutput::inputEvent).toList());
    assertEquals(List.of(4, 2, 2), hec.requestSizes());
  }

  @Test
  void everyEventRefused_doesNotGrowTheStackPerRefusal() throws Exception {
    hec = FakeHec.replying(lines -> refusingEventNamed(lines, firstName(lines), 6, 0));
    List<Integer> depths = Collections.synchronizedList(new ArrayList<>());
    OkHttpClient depthRecording =
        SplunkHecSinkCommand.buildHttpClient(true)
            .newBuilder()
            .eventListener(
                new okhttp3.EventListener() {
                  @Override
                  public void callStart(okhttp3.Call call) {
                    depths.add(Thread.currentThread().getStackTrace().length);
                  }
                })
            .build();
    String[] names = new String[200];
    for (int i = 0; i < names.length; i++) {
      names[i] = "n" + i;
    }

    SimpleSinkCommand.FlushResult result =
        fastRetryingFlusher(hec.url(), depthRecording, names.length, null)
            .flush(events(names), Map.of());

    assertEquals(200, result.errorOutputList().size());
    assertEquals(200, depths.size());
    assertEquals(depths.getFirst(), depths.getLast());
  }

  private static String firstName(List<String> lines) {
    String line = lines.getFirst();
    int start = line.indexOf("\"msg\":\"") + 7;
    return line.substring(start, line.indexOf('"', start));
  }

  @ParameterizedTest
  @ValueSource(ints = {10, 11})
  void dataChannelRefusal_withStore_failsOnceWithAClearReasonAndIsNotStored(int code)
      throws Exception {
    hec = FakeHec.replying(lines -> Reply.hec(400, code, "Data channel is missing"));
    SplunkHecSinkFlusher flusher = fastRetryingFlusher(2);
    enableStore(flusher);

    SimpleSinkCommand.FlushResult result = flusher.flush(events("a", "b"), Map.of());

    assertEquals(2, result.errorOutputList().size());
    assertTrue(
        result.errorOutputList().getFirst().errorMessage().contains("indexer acknowledgment"));
    assertFalse(store.isBuffering());
    assertEquals(List.of(2), hec.requestSizes());
  }

  @Test
  void boundedInterruptAfterPartOfASplit_isRethrown() throws Exception {
    CountDownLatch secondSent = new CountDownLatch(1);
    hec =
        FakeHec.replying(
            lines -> {
              if (lines.size() > 1) {
                return Reply.hec(413, 27, "Content too large");
              }
              if (contains(lines, "a")) {
                return Reply.ok();
              }
              secondSent.countDown();
              try {
                Thread.sleep(5_000);
              } catch (InterruptedException ignored) {
              }
              return Reply.ok();
            });
    var hooks = boundedHooks();
    AtomicReference<Throwable> thrown = new AtomicReference<>();
    try (var sink = flusher(100, JobContext.builder().executionHooks(hooks).build())) {
      Thread writer =
          new Thread(
              () -> {
                try {
                  sink.flushBounded(events("a", "b"), Map.of(), hooks);
                } catch (Throwable t) {
                  thrown.set(t);
                }
              });
      writer.start();
      assertTrue(secondSent.await(5, java.util.concurrent.TimeUnit.SECONDS));
      writer.interrupt();
      writer.join(5_000);
      sink.abort();
    }
    assertInstanceOf(InterruptedException.class, thrown.get());
  }

  @Test
  void refusedConfiguredIndex_withoutStore_failsEveryEventWithoutItsOwnIndexInOneGo()
      throws Exception {
    hec = FakeHec.replying(lines -> refusingEventNamed(lines, "e0", 7, 1));
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events =
        withIndexes(null, null, "main", null);

    SimpleSinkCommand.FlushResult result = flusher(4).flush(events, Map.of());

    assertEquals(1, result.successCount());
    assertEquals(
        List.of(0, 1, 3).stream().map(i -> events.rawAndPreparedList().get(i).getLeft()).toList(),
        result.errorOutputList().stream().map(ErrorOutput::inputEvent).toList());
    assertEquals(List.of(4, 1), hec.requestSizes());
  }

  @Test
  void interruptAfterPartOfASplit_keepsWhatWasDelivered() throws Exception {
    CountDownLatch secondSent = new CountDownLatch(1);
    hec =
        FakeHec.replying(
            lines -> {
              if (lines.size() > 1) {
                return Reply.hec(413, 27, "Content too large");
              }
              if (contains(lines, "a")) {
                return Reply.ok();
              }
              secondSent.countDown();
              try {
                Thread.sleep(5_000);
              } catch (InterruptedException ignored) {
              }
              return Reply.ok();
            });
    SplunkHecSinkFlusher flusher = flusher(2);
    AtomicReference<Object> outcome = new AtomicReference<>();
    Thread writer =
        new Thread(
            () -> {
              try {
                outcome.set(flusher.flush(events("a", "b"), Map.of()));
              } catch (Throwable t) {
                outcome.set(t);
              }
            });
    writer.start();
    assertTrue(secondSent.await(5, java.util.concurrent.TimeUnit.SECONDS));
    writer.interrupt();
    writer.join(5_000);

    SimpleSinkCommand.FlushResult result =
        assertInstanceOf(SimpleSinkCommand.FlushResult.class, outcome.get());
    assertEquals(1, result.successCount());
    assertEquals(1, result.errorOutputList().size());
  }

  @Test
  void boundedConnectionLostOnTheFirstHalfOfASplit_countsTheOtherHalfNotAttempted()
      throws Exception {
    hec =
        FakeHec.replying(
            lines ->
                lines.size() > 2 ? Reply.hec(413, 27, "Content too large") : Reply.NO_RESPONSE);
    var hooks = boundedHooks();
    try (var sink = flusher(100, JobContext.builder().executionHooks(hooks).build())) {
      var outcome = sink.flushBounded(events("a", "b", "c", "d"), Map.of(), hooks).effectOutcome();
      assertEquals(2L, outcome.attemptedCount());
      assertEquals(2L, outcome.unknownCount());
      assertEquals(2L, outcome.notAttemptedCount());
      sink.abort();
    }
    assertEquals(List.of(4, 2), hec.requestSizes());
  }

  private static Reply refusingE0ThenDropping(List<String> lines) {
    return lines.size() > 1 ? refusingEventNamed(lines, "e0", 7, 1) : Reply.NO_RESPONSE;
  }

  @Test
  void connectionLostResendingTheOwnIndexEvent_failsExactlyThatEventToo() throws Exception {
    hec = FakeHec.replying(SplunkHecSinkFlusherTest::refusingE0ThenDropping);
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events =
        withIndexes(null, null, "main", null);

    SimpleSinkCommand.FlushResult result = fastRetryingFlusher(4).flush(events, Map.of());

    assertEquals(0, result.successCount());
    assertEquals(
        List.of(0, 1, 3, 2).stream()
            .map(i -> events.rawAndPreparedList().get(i).getLeft())
            .toList(),
        result.errorOutputList().stream().map(ErrorOutput::inputEvent).toList());
  }

  @Test
  void boundedConnectionLostResendingTheOwnIndexEvent_countsOnlyThatEventUnknown()
      throws Exception {
    hec = FakeHec.replying(SplunkHecSinkFlusherTest::refusingE0ThenDropping);
    SimpleSinkCommand.PreparedInputEvents<SplunkHecOutboundEvent> events =
        withIndexes(null, null, "main", null);
    var hooks = boundedHooks();
    try (var sink = flusher(100, JobContext.builder().executionHooks(hooks).build())) {
      var result = sink.flushBounded(events, Map.of(), hooks);
      var outcome = result.effectOutcome();
      assertEquals(4L, outcome.attemptedCount());
      assertEquals(0L, outcome.acknowledgedCount());
      assertEquals(3L, outcome.definiteFailureCount());
      assertEquals(1L, outcome.unknownCount());
      assertEquals(0L, outcome.notAttemptedCount());
      assertEquals(
          List.of(0, 1, 3, 2).stream()
              .map(i -> events.rawAndPreparedList().get(i).getLeft())
              .toList(),
          result.errorOutputList().stream().map(ErrorOutput::inputEvent).toList());
      sink.abort();
    }
    assertEquals(List.of(4, 1), hec.requestSizes());
  }
}
