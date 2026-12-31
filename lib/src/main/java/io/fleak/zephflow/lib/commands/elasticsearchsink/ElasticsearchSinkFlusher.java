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

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;

import com.fasterxml.jackson.databind.JsonNode;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.execution.*;
import io.fleak.zephflow.lib.commands.sink.BoundedFlushException;
import io.fleak.zephflow.lib.commands.sink.DestinationErrors;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

@Slf4j
public class ElasticsearchSinkFlusher
    implements SimpleSinkCommand.Flusher<ElasticsearchOutboundDoc> {

  private static final String BULK_FAILED = "Elasticsearch bulk request failed";

  private static final String UNREADABLE_RESPONSE = "Elasticsearch returned an unreadable response";

  private final String host;
  private final String index;
  private final String authHeader;
  private final HttpClient httpClient;
  private final Map<String, String> extraQueryParams;

  public ElasticsearchSinkFlusher(
      String host,
      String index,
      String username,
      String password,
      Map<String, String> extraQueryParams) {
    this.host = host.endsWith("/") ? host.substring(0, host.length() - 1) : host;
    this.index = index;
    this.extraQueryParams = extraQueryParams;
    this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(30)).build();

    if (StringUtils.isNotBlank(username) && StringUtils.isNotBlank(password)) {
      String credentials = username + ":" + password;
      this.authHeader =
          "Basic "
              + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
    } else {
      this.authHeader = null;
    }
  }

  @Override
  public SimpleSinkCommand.FlushResult flush(
      SimpleSinkCommand.PreparedInputEvents<ElasticsearchOutboundDoc> preparedInputEvents,
      Map<String, String> metricTags)
      throws Exception {
    return flushInternal(preparedInputEvents, null);
  }

  @Override
  public SimpleSinkCommand.FlushResult flushBounded(
      SimpleSinkCommand.PreparedInputEvents<ElasticsearchOutboundDoc> events,
      Map<String, String> tags,
      ExecutionHooks hooks)
      throws Exception {
    return flushInternal(events, hooks);
  }

  /**
   * Throws when Elasticsearch could not take the documents: the request failed, its response was
   * unreadable or did not hold one result per document, or the request or a document got a status
   * that is not about the document (401, 403, 404, 408, 429 or 5xx). Documents with any other error
   * status, such as 400 for a document the mapping cannot take or 409, come back as error results,
   * as does a whole request rejected with such a status (400, 413). A missing ingest pipeline is
   * also reported per document as 400, so its documents are dropped the same way.
   */
  @Override
  public SimpleSinkCommand.FlushResult flushNow(
      SimpleSinkCommand.PreparedInputEvents<ElasticsearchOutboundDoc> preparedInputEvents,
      Map<String, String> metricTags)
      throws Exception {
    List<ElasticsearchOutboundDoc> docs = preparedInputEvents.preparedList();
    if (docs.isEmpty()) {
      return new SimpleSinkCommand.FlushResult(0, 0, List.of());
    }
    BulkPayload payload = prepareBulkPayload(docs);
    HttpResponse<String> response;
    try {
      response =
          httpClient.send(
              buildBulkRequest(payload.bodyBytes()).build(), HttpResponse.BodyHandlers.ofString());
    } catch (IOException unreachable) {
      throw new DestinationFailureException(
          "Elasticsearch could not be reached", unreachable, List.of());
    }
    int status = response.statusCode();
    if (status != 200) {
      if (DestinationErrors.isDestinationStatus(status)) {
        throw new DestinationFailureException(bulkFailed(response), null, List.of());
      }
      return failedBulkResponse(preparedInputEvents, response, false);
    }
    JsonNode bulkResponse;
    try {
      bulkResponse = OBJECT_MAPPER.readTree(response.body());
    } catch (IOException unreadable) {
      throw new DestinationFailureException(UNREADABLE_RESPONSE, unreadable, List.of());
    }
    JsonNode items = bulkResponse.path("items");
    if (items.size() != docs.size()) {
      throw new DestinationFailureException(
          "Elasticsearch returned " + items.size() + " results for " + docs.size() + " documents",
          null,
          List.of());
    }
    for (JsonNode item : items) {
      JsonNode indexResult = item.path("index");
      int documentStatus = indexResult.path("status").asInt(200);
      if (DestinationErrors.isDestinationStatus(documentStatus)) {
        throw new DestinationFailureException(
            DestinationErrors.describe(
                "Elasticsearch could not index a document", errorType(indexResult), documentStatus),
            null,
            List.of());
      }
    }
    return ordinaryBulkResult(preparedInputEvents, bulkResponse, payload);
  }

  /** The status and the error type of the response, never its body, which can name hosts. */
  private static String bulkFailed(HttpResponse<String> response) {
    JsonNode body;
    try {
      body = OBJECT_MAPPER.readTree(response.body());
    } catch (IOException notJson) {
      return DestinationErrors.describe(BULK_FAILED, null, response.statusCode());
    }
    return DestinationErrors.describe(BULK_FAILED, errorType(body), response.statusCode());
  }

  private static String documentRejected(JsonNode indexResult, int status) {
    return DestinationErrors.describe(
        "Elasticsearch rejected the document", errorType(indexResult), status);
  }

  /** The {@code error.type} of a response or of a document's result, or null. */
  private static String errorType(JsonNode result) {
    return result.path("error").path("type").textValue();
  }

  private SimpleSinkCommand.FlushResult flushInternal(
      SimpleSinkCommand.PreparedInputEvents<ElasticsearchOutboundDoc> preparedInputEvents,
      ExecutionHooks hooks)
      throws Exception {
    List<ElasticsearchOutboundDoc> docs = preparedInputEvents.preparedList();
    if (docs.isEmpty()) {
      return new SimpleSinkCommand.FlushResult(0, 0, List.of());
    }

    BulkPayload payload = prepareBulkPayload(docs);
    HttpRequest.Builder builder = buildBulkRequest(payload.bodyBytes());

    if (hooks != null) {
      try {
        hooks.control().checkpoint();
      } catch (ExecutionStoppedException stopped) {
        throw new BoundedFlushException(
            new SimpleSinkCommand.FlushResult(
                0,
                0,
                List.of(),
                new EffectOutcome(
                    0L,
                    0L,
                    0L,
                    0L,
                    (long) docs.size(),
                    "none",
                    EffectOutcome.Delivery.NOT_ATTEMPTED)),
            stopped);
      }
    }
    HttpResponse<String> response =
        httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());

    if (response.statusCode() != 200) {
      return failedBulkResponse(preparedInputEvents, response, hooks != null);
    }

    JsonNode bulkResponse;
    try {
      bulkResponse = OBJECT_MAPPER.readTree(response.body());
    } catch (IOException unreadable) {
      throw new IllegalStateException(UNREADABLE_RESPONSE, unreadable);
    }
    return hooks != null
        ? boundedItems(preparedInputEvents, bulkResponse, payload.docBytes())
        : ordinaryBulkResult(preparedInputEvents, bulkResponse, payload);
  }

  private BulkPayload prepareBulkPayload(List<ElasticsearchOutboundDoc> docs) throws Exception {
    var metaNode = OBJECT_MAPPER.createObjectNode();
    metaNode.putObject("index").put("_index", index);
    String actionMeta = OBJECT_MAPPER.writeValueAsString(metaNode);
    int actionMetaBytes = actionMeta.getBytes(StandardCharsets.UTF_8).length;
    // Per-doc NDJSON byte sizes, so a partial failure can report only what actually got indexed.
    long[] docBytes = new long[docs.size()];
    StringBuilder ndjson = new StringBuilder();
    for (int i = 0; i < docs.size(); i++) {
      String jsonPayload = docs.get(i).jsonPayload();
      ndjson.append(actionMeta).append("\n");
      ndjson.append(jsonPayload).append("\n");
      // action-meta line + its newline + payload line + its newline
      docBytes[i] = actionMetaBytes + 1L + jsonPayload.getBytes(StandardCharsets.UTF_8).length + 1L;
    }

    byte[] bodyBytes = ndjson.toString().getBytes(StandardCharsets.UTF_8);
    return new BulkPayload(bodyBytes, docBytes);
  }

  private HttpRequest.Builder buildBulkRequest(byte[] bodyBytes) {
    String url = host + "/_bulk" + buildQueryString(extraQueryParams);

    HttpRequest.Builder builder =
        HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Content-Type", "application/x-ndjson")
            .POST(HttpRequest.BodyPublishers.ofByteArray(bodyBytes))
            .timeout(Duration.ofSeconds(60));

    if (authHeader != null) {
      builder.header("Authorization", authHeader);
    }

    return builder;
  }

  private static SimpleSinkCommand.FlushResult failedBulkResponse(
      SimpleSinkCommand.PreparedInputEvents<ElasticsearchOutboundDoc> preparedInputEvents,
      HttpResponse<String> response,
      boolean bounded) {
    if (!bounded)
      log.error(
          "Elasticsearch bulk request failed with status {}: {}",
          response.statusCode(),
          response.body());
    String message = bulkFailed(response);
    boolean destinationFailure = DestinationErrors.isDestinationStatus(response.statusCode());
    List<ErrorOutput> errors =
        preparedInputEvents.rawAndPreparedList().stream()
            .map(p -> new ErrorOutput(p.getLeft(), message, destinationFailure))
            .toList();
    if (bounded) {
      boolean rejected =
          response.statusCode() >= 400
              && response.statusCode() < 500
              && response.statusCode() != 408;
      return boundedReceipt(
          preparedInputEvents.preparedList().size(),
          0,
          rejected ? preparedInputEvents.preparedList().size() : 0,
          0,
          errors);
    }
    return new SimpleSinkCommand.FlushResult(0, 0, errors);
  }

  private static SimpleSinkCommand.FlushResult ordinaryBulkResult(
      SimpleSinkCommand.PreparedInputEvents<ElasticsearchOutboundDoc> preparedInputEvents,
      JsonNode bulkResponse,
      BulkPayload payload) {
    boolean hasErrors = bulkResponse.path("errors").asBoolean(false);
    if (!hasErrors) {
      log.debug(
          "Successfully indexed {} documents to Elasticsearch",
          preparedInputEvents.preparedList().size());
      return new SimpleSinkCommand.FlushResult(
          preparedInputEvents.preparedList().size(), payload.bodyBytes().length, List.of());
    }

    List<ErrorOutput> errors = new ArrayList<>();
    int successCount = 0;
    long flushedDataSize = 0;
    JsonNode items = bulkResponse.path("items");
    var rawAndPrepared = preparedInputEvents.rawAndPreparedList();
    for (int i = 0; i < items.size(); i++) {
      JsonNode item = items.get(i);
      JsonNode indexResult = item.path("index");
      int status = indexResult.path("status").asInt(200);
      if (status >= 200 && status < 300) {
        successCount++;
        if (i < payload.docBytes().length) {
          flushedDataSize += payload.docBytes()[i];
        }
      } else if (i < rawAndPrepared.size()) {
        errors.add(
            new ErrorOutput(
                rawAndPrepared.get(i).getLeft(),
                documentRejected(indexResult, status),
                DestinationErrors.isDestinationStatus(status)));
      }
    }

    log.debug("Elasticsearch bulk: {} succeeded, {} failed", successCount, errors.size());
    return new SimpleSinkCommand.FlushResult(successCount, flushedDataSize, errors);
  }

  private record BulkPayload(byte[] bodyBytes, long[] docBytes) {}

  private static SimpleSinkCommand.FlushResult boundedItems(
      SimpleSinkCommand.PreparedInputEvents<ElasticsearchOutboundDoc> events,
      JsonNode response,
      long[] docBytes) {
    List<ErrorOutput> errors = new ArrayList<>();
    int acknowledged = 0;
    int rejected = 0;
    long bytes = 0;
    JsonNode items = response.path("items");
    for (int i = 0; i < events.rawAndPreparedList().size(); i++) {
      JsonNode item = items.isArray() && i < items.size() ? items.get(i).path("index") : null;
      JsonNode status = item == null ? null : item.get("status");
      if (status != null
          && status.isIntegralNumber()
          && status.intValue() >= 200
          && status.intValue() < 300) {
        acknowledged++;
        bytes += docBytes[i];
      } else if (status != null
          && status.isIntegralNumber()
          && status.intValue() >= 400
          && status.intValue() < 600) {
        rejected++;
        errors.add(
            new ErrorOutput(
                events.rawAndPreparedList().get(i).getLeft(),
                documentRejected(item, status.intValue())));
      } else {
        errors.add(
            new ErrorOutput(
                events.rawAndPreparedList().get(i).getLeft(),
                "Elasticsearch delivery acknowledgement unavailable"));
      }
    }
    return boundedReceipt(
        events.rawAndPreparedList().size(), acknowledged, rejected, bytes, errors);
  }

  private static SimpleSinkCommand.FlushResult boundedReceipt(
      int attempted, int acknowledged, int rejected, long bytes, List<ErrorOutput> errors) {
    long unknown = attempted - acknowledged - rejected;
    return new SimpleSinkCommand.FlushResult(
        acknowledged,
        bytes,
        errors,
        new EffectOutcome(
            (long) attempted,
            (long) acknowledged,
            (long) rejected,
            unknown,
            0L,
            "elasticsearch_bulk_receipt",
            acknowledged == attempted
                ? EffectOutcome.Delivery.ACKNOWLEDGED
                : acknowledged > 0
                    ? EffectOutcome.Delivery.PARTIAL
                    : unknown > 0
                        ? EffectOutcome.Delivery.UNKNOWN
                        : EffectOutcome.Delivery.FAILED));
  }

  @Override
  public void close() {}

  static String buildQueryString(Map<String, String> params) {
    if (params == null || params.isEmpty()) return "";
    return "?"
        + params.entrySet().stream()
            .map(
                e ->
                    URLEncoder.encode(e.getKey(), StandardCharsets.UTF_8)
                        + "="
                        + URLEncoder.encode(e.getValue(), StandardCharsets.UTF_8))
            .collect(java.util.stream.Collectors.joining("&"));
  }
}
