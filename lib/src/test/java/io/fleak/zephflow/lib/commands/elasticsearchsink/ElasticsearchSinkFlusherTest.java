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
package io.fleak.zephflow.lib.commands.elasticsearchsink;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.execution.*;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.BoundedFlushException;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class ElasticsearchSinkFlusherTest {

  @Test
  void buildQueryString_nullParams_returnsEmpty() {
    assertEquals("", ElasticsearchSinkFlusher.buildQueryString(null));
  }

  @Test
  void buildQueryString_emptyMap_returnsEmpty() {
    assertEquals("", ElasticsearchSinkFlusher.buildQueryString(Map.of()));
  }

  @Test
  void buildQueryString_singleEntryWithCommaInValue_encodesCorrectly() {
    Map<String, String> params = Map.of("_stream_fields", "service,env,namespace");
    assertEquals(
        "?_stream_fields=service%2Cenv%2Cnamespace",
        ElasticsearchSinkFlusher.buildQueryString(params));
  }

  @Test
  void buildQueryString_twoEntries_containsBothPairs() {
    Map<String, String> params = new LinkedHashMap<>();
    params.put("foo", "bar");
    params.put("baz", "qux");
    String result = ElasticsearchSinkFlusher.buildQueryString(params);
    assertTrue(result.startsWith("?"), "Should start with '?'");
    assertTrue(result.contains("foo=bar"), "Should contain foo=bar");
    assertTrue(result.contains("baz=qux"), "Should contain baz=qux");
    assertTrue(result.contains("&"), "Should contain '&' separator");
  }

  @Test
  void boundedBulkKeepsKnownRejectionsAndDoesNotInventMissingReceipts() throws Exception {
    for (String body :
        List.of(
            "{\"errors\":true,\"items\":[{\"index\":{\"status\":201}},{\"index\":{\"status\":400}}]}",
            "{\"errors\":true,\"items\":[{\"index\":{\"status\":201}}]}",
            "{\"errors\":false,\"items\":[{\"index\":{\"status\":201}},{\"index\":{}}]}")) {
      try (FakeEs es = FakeEs.serving(body)) {
        var flusher = new ElasticsearchSinkFlusher(es.host(), "idx", null, null, Map.of());
        var result = flusher.flushBounded(twoDocs(), Map.of(), hooks(() -> {}));
        assertEquals(2L, result.effectOutcome().attemptedCount());
        assertEquals(1L, result.effectOutcome().acknowledgedCount());
        assertEquals(body.contains("400") ? 1L : 0L, result.effectOutcome().definiteFailureCount());
        assertEquals(body.contains("400") ? 0L : 1L, result.effectOutcome().unknownCount());
        assertEquals(EffectOutcome.Delivery.PARTIAL, result.effectOutcome().delivery());
        assertEquals(1, result.errorOutputList().size());
        assertEquals(1, es.requests().get());
      }
    }
  }

  @Test
  void boundedCancellationBeforeHttpProducesNoRemoteAttempt() throws Exception {
    try (FakeEs es = FakeEs.serving("{}")) {
      var flusher = new ElasticsearchSinkFlusher(es.host(), "idx", null, null, Map.of());
      var stopped =
          assertThrows(
              BoundedFlushException.class,
              () ->
                  flusher.flushBounded(
                      twoDocs(),
                      Map.of(),
                      hooks(
                          () -> {
                            throw new ExecutionStoppedException("cancelled");
                          })));
      assertEquals(0L, stopped.result().effectOutcome().attemptedCount());
      assertEquals(0L, stopped.result().effectOutcome().unknownCount());
      assertEquals(2L, stopped.result().effectOutcome().notAttemptedCount());
      assertEquals(0, es.requests().get());
    }
  }

  private static ExecutionHooks hooks(ExecutionControl control) {
    return new ExecutionHooks(
        control,
        new ExecutionHooks.Effects() {
          public long started() {
            return 1;
          }

          public void finished(long id, EffectOutcome outcome) {}
        },
        Runnable::run);
  }

  private static final String DOC_A = "{\"a\":1}";
  private static final String DOC_B = "{\"b\":2}";

  /** Serves one canned _bulk response and records the request body it received. */
  private record FakeEs(HttpServer server, AtomicReference<byte[]> lastBody, AtomicInteger requests)
      implements AutoCloseable {
    static FakeEs serving(String bulkResponseJson) throws IOException {
      return serving(200, bulkResponseJson);
    }

    static FakeEs serving(int status, String bulkResponseJson) throws IOException {
      HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      AtomicReference<byte[]> lastBody = new AtomicReference<>();
      AtomicInteger requests = new AtomicInteger();
      server.createContext(
          "/_bulk",
          exchange -> {
            requests.incrementAndGet();
            lastBody.set(exchange.getRequestBody().readAllBytes());
            byte[] out = bulkResponseJson.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, out.length);
            try (OutputStream os = exchange.getResponseBody()) {
              os.write(out);
            }
          });
      server.start();
      return new FakeEs(server, lastBody, requests);
    }

    String host() {
      return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @Override
    public void close() {
      server.stop(0);
    }
  }

  @Test
  void flushNowThrowsWhenElasticsearchRejectsADocumentWithTooManyRequests() throws Exception {
    try (FakeEs es =
        FakeEs.serving(
            "{\"errors\":true,\"items\":[{\"index\":{\"status\":201}},"
                + "{\"index\":{\"status\":429,\"error\":{\"reason\":\"rejected execution\"}}}]}")) {
      ElasticsearchSinkFlusher flusher =
          new ElasticsearchSinkFlusher(es.host(), "idx", null, null, Map.of());

      DestinationFailureException failure =
          assertThrows(
              DestinationFailureException.class, () -> flusher.flushNow(twoDocs(), Map.of()));

      assertEquals("Elasticsearch could not index a document (HTTP 429)", failure.getMessage());
    }
  }

  @Test
  void flushNowThrowsWhenTheBulkRequestIsUnavailable() throws Exception {
    try (FakeEs es = FakeEs.serving(503, "unavailable")) {
      ElasticsearchSinkFlusher flusher =
          new ElasticsearchSinkFlusher(es.host(), "idx", null, null, Map.of());

      DestinationFailureException failure =
          assertThrows(
              DestinationFailureException.class, () -> flusher.flushNow(twoDocs(), Map.of()));

      assertEquals("Elasticsearch bulk request failed (HTTP 503)", failure.getMessage());
    }
  }

  @Test
  void flushNowThrowsWhenElasticsearchCannotBeReached() throws Exception {
    String host;
    try (FakeEs es = FakeEs.serving("{}")) {
      host = es.host();
    }
    ElasticsearchSinkFlusher flusher =
        new ElasticsearchSinkFlusher(host, "idx", null, null, Map.of());

    assertThrows(DestinationFailureException.class, () -> flusher.flushNow(twoDocs(), Map.of()));
  }

  @Test
  void flushNowReturnsADocumentElasticsearchCannotMap() throws Exception {
    try (FakeEs es =
        FakeEs.serving(
            "{\"errors\":true,\"items\":[{\"index\":{\"status\":201}},"
                + "{\"index\":{\"status\":400,\"error\":{\"reason\":\"failed to parse\"}}}]}")) {
      ElasticsearchSinkFlusher flusher =
          new ElasticsearchSinkFlusher(es.host(), "idx", null, null, Map.of());

      RecordFleakData first = (RecordFleakData) FleakData.wrap(Map.of("doc", "a"));
      RecordFleakData second = (RecordFleakData) FleakData.wrap(Map.of("doc", "b"));
      SimpleSinkCommand.PreparedInputEvents<ElasticsearchOutboundDoc> docs =
          new SimpleSinkCommand.PreparedInputEvents<>();
      docs.add(first, new ElasticsearchOutboundDoc(DOC_A));
      docs.add(second, new ElasticsearchOutboundDoc(DOC_B));

      SimpleSinkCommand.FlushResult result = flusher.flushNow(docs, Map.of());

      assertEquals(
          new SimpleSinkCommand.FlushResult(
              1,
              ("{\"index\":{\"_index\":\"idx\"}}\n" + DOC_A + "\n").length(),
              List.of(new ErrorOutput(second, "Elasticsearch rejected the document (HTTP 400)"))),
          result);
    }
  }

  @Test
  void flushNowThrowsWhenElasticsearchReturnsNoResultForADocument() throws Exception {
    try (FakeEs es = FakeEs.serving("{\"errors\":false,\"items\":[]}")) {
      ElasticsearchSinkFlusher flusher =
          new ElasticsearchSinkFlusher(es.host(), "idx", null, null, Map.of());

      DestinationFailureException failure =
          assertThrows(
              DestinationFailureException.class, () -> flusher.flushNow(twoDocs(), Map.of()));

      assertEquals("Elasticsearch returned 0 results for 2 documents", failure.getMessage());
    }
  }

  private static SimpleSinkCommand.PreparedInputEvents<ElasticsearchOutboundDoc> twoDocs() {
    RecordFleakData raw = (RecordFleakData) FleakData.wrap(Map.of("k", "v"));
    SimpleSinkCommand.PreparedInputEvents<ElasticsearchOutboundDoc> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    events.add(raw, new ElasticsearchOutboundDoc(DOC_A));
    events.add(raw, new ElasticsearchOutboundDoc(DOC_B));
    return events;
  }

  @Test
  void flushAllIndexed_reportsFullBodySize() throws Exception {
    try (FakeEs es = FakeEs.serving("{\"errors\":false,\"items\":[]}")) {
      ElasticsearchSinkFlusher flusher =
          new ElasticsearchSinkFlusher(es.host(), "idx", null, null, Map.of());

      SimpleSinkCommand.FlushResult result = flusher.flush(twoDocs(), Map.of());

      assertEquals(2, result.successCount());
      assertEquals(es.lastBody().get().length, result.flushedDataSize());
    }
  }

  /**
   * On a partial failure the flusher used to report the entire request body, crediting bytes for
   * documents Elasticsearch rejected. It must report only the NDJSON of the indexed ones.
   */
  @Test
  void flushPartialFailure_reportsOnlyIndexedDocBytes() throws Exception {
    String bulkResponse =
        "{\"errors\":true,\"items\":["
            + "{\"index\":{\"status\":201}},"
            + "{\"index\":{\"status\":400,\"error\":{\"reason\":\"mapper_parsing_exception\"}}}"
            + "]}";
    try (FakeEs es = FakeEs.serving(bulkResponse)) {
      ElasticsearchSinkFlusher flusher =
          new ElasticsearchSinkFlusher(es.host(), "idx", null, null, Map.of());

      SimpleSinkCommand.FlushResult result = flusher.flush(twoDocs(), Map.of());

      assertEquals(1, result.successCount());
      assertEquals(1, result.errorOutputList().size());

      int fullBody = es.lastBody().get().length;
      // action-meta line + newline + the one accepted doc + newline.
      int actionMeta = "{\"index\":{\"_index\":\"idx\"}}".getBytes(StandardCharsets.UTF_8).length;
      long expected = actionMeta + 1 + DOC_A.getBytes(StandardCharsets.UTF_8).length + 1;
      assertEquals(expected, result.flushedDataSize());
      assertTrue(
          result.flushedDataSize() < fullBody, "must not credit bytes for the rejected document");
    }
  }

  private static final String MAPPING_REJECTION =
      "{\"errors\":true,\"items\":[{\"index\":{\"status\":201}},"
          + "{\"index\":{\"status\":400,\"error\":{\"type\":\"mapper_parsing_exception\","
          + "\"reason\":\"failed to parse field [host] on node es-1.collector.internal.example\"}}}]}";

  @Test
  void flushNowNamesTheStatusAndErrorTypeInsteadOfTheResponseBody() throws Exception {
    try (FakeEs es =
        FakeEs.serving(
            503,
            "{\"error\":{\"type\":\"cluster_block_exception\",\"reason\":\"index [logs] blocked"
                + " on node es-1.collector.internal.example\"},\"status\":503}")) {
      ElasticsearchSinkFlusher flusher =
          new ElasticsearchSinkFlusher(es.host(), "idx", null, null, Map.of());

      DestinationFailureException failure =
          assertThrows(
              DestinationFailureException.class, () -> flusher.flushNow(twoDocs(), Map.of()));

      assertEquals(
          "Elasticsearch bulk request failed (cluster_block_exception, HTTP 503)",
          failure.getMessage());
    }
  }

  @Test
  void flushNowNamesTheErrorTypeOfADocumentInsteadOfItsReason() throws Exception {
    try (FakeEs es =
        FakeEs.serving(
            "{\"errors\":true,\"items\":[{\"index\":{\"status\":429,\"error\":{\"type\":"
                + "\"es_rejected_execution_exception\",\"reason\":\"rejected execution on node"
                + " es-1.collector.internal.example\"}}},{\"index\":{\"status\":201}}]}")) {
      ElasticsearchSinkFlusher flusher =
          new ElasticsearchSinkFlusher(es.host(), "idx", null, null, Map.of());

      DestinationFailureException failure =
          assertThrows(
              DestinationFailureException.class, () -> flusher.flushNow(twoDocs(), Map.of()));

      assertEquals(
          "Elasticsearch could not index a document (es_rejected_execution_exception, HTTP 429)",
          failure.getMessage());
    }
  }

  @Test
  void flushNowSaysElasticsearchCouldNotBeReached() throws Exception {
    String host;
    try (FakeEs es = FakeEs.serving("{}")) {
      host = es.host();
    }
    ElasticsearchSinkFlusher flusher =
        new ElasticsearchSinkFlusher(host, "idx", null, null, Map.of());

    DestinationFailureException failure =
        assertThrows(
            DestinationFailureException.class, () -> flusher.flushNow(twoDocs(), Map.of()));

    assertEquals("Elasticsearch could not be reached", failure.getMessage());
  }

  @Test
  void aRejectedDocumentNamesTheErrorTypeInsteadOfItsReason() throws Exception {
    try (FakeEs es = FakeEs.serving(MAPPING_REJECTION)) {
      ElasticsearchSinkFlusher flusher =
          new ElasticsearchSinkFlusher(es.host(), "idx", null, null, Map.of());
      SimpleSinkCommand.PreparedInputEvents<ElasticsearchOutboundDoc> docs = twoDocs();
      RecordFleakData second = docs.rawAndPreparedList().get(1).getLeft();
      List<ErrorOutput> expected =
          List.of(
              new ErrorOutput(
                  second,
                  "Elasticsearch rejected the document (mapper_parsing_exception, HTTP 400)"));

      assertEquals(
          List.of(expected, expected, expected),
          List.of(
              flusher.flushNow(docs, Map.of()).errorOutputList(),
              flusher.flush(docs, Map.of()).errorOutputList(),
              flusher.flushBounded(docs, Map.of(), hooks(() -> {})).errorOutputList()));
    }
  }

  @Test
  void aServerErrorIsTheDestinationsAndNotTheDocuments() throws Exception {
    try (FakeEs es = FakeEs.serving(503, "{}")) {
      ElasticsearchSinkFlusher flusher =
          new ElasticsearchSinkFlusher(es.host(), "idx", null, null, Map.of());

      List<ErrorOutput> errors = flusher.flush(twoDocs(), Map.of()).errorOutputList();

      assertEquals(2, errors.stream().filter(ErrorOutput::destinationFailure).count());
    }
  }

  @Test
  void aFailedBulkRequestNamesTheStatusInsteadOfTheResponseBody() throws Exception {
    try (FakeEs es =
        FakeEs.serving(400, "<html>Bad request from proxy.collector.internal.example</html>")) {
      ElasticsearchSinkFlusher flusher =
          new ElasticsearchSinkFlusher(es.host(), "idx", null, null, Map.of());
      SimpleSinkCommand.PreparedInputEvents<ElasticsearchOutboundDoc> docs = twoDocs();
      String failed = "Elasticsearch bulk request failed (HTTP 400)";
      List<ErrorOutput> expected =
          List.of(
              new ErrorOutput(docs.rawAndPreparedList().get(0).getLeft(), failed),
              new ErrorOutput(docs.rawAndPreparedList().get(1).getLeft(), failed));

      assertEquals(
          List.of(expected, expected, expected),
          List.of(
              flusher.flushNow(docs, Map.of()).errorOutputList(),
              flusher.flush(docs, Map.of()).errorOutputList(),
              flusher.flushBounded(docs, Map.of(), hooks(() -> {})).errorOutputList()));
    }
  }

  @Test
  void anUnreadableSuccessResponseQuotesNoneOfItsBody() throws Exception {
    try (FakeEs es = FakeEs.serving("<html>Served by proxy.collector.internal.example</html>")) {
      ElasticsearchSinkFlusher flusher =
          new ElasticsearchSinkFlusher(es.host(), "idx", null, null, Map.of());
      SimpleSinkCommand.PreparedInputEvents<ElasticsearchOutboundDoc> docs = twoDocs();

      List<String> messages =
          List.of(
              assertThrows(IllegalStateException.class, () -> flusher.flush(docs, Map.of()))
                  .getMessage(),
              assertThrows(
                      IllegalStateException.class,
                      () -> flusher.flushBounded(docs, Map.of(), hooks(() -> {})))
                  .getMessage());

      String unreadable = "Elasticsearch returned an unreadable response";
      assertEquals(List.of(unreadable, unreadable), messages);
    }
  }
}
