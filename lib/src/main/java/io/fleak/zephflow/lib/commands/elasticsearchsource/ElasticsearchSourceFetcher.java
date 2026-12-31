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
package io.fleak.zephflow.lib.commands.elasticsearchsource;

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.fleak.zephflow.lib.commands.source.CommitStrategy;
import io.fleak.zephflow.lib.commands.source.Fetcher;
import io.fleak.zephflow.lib.commands.source.NoCommitStrategy;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

@Slf4j
public class ElasticsearchSourceFetcher implements Fetcher<ElasticsearchDocument> {

  private static final ObjectReader VALUE_READER =
      OBJECT_MAPPER
          .readerFor(JsonNode.class)
          .without(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

  private final String host;
  private final String index;
  private final String query;
  private final String scrollTimeout;
  private final int batchSize;
  private final HttpClient httpClient;
  private final String authHeader;

  private String scrollId;
  private boolean exhausted = false;
  private long documentsRead;

  public ElasticsearchSourceFetcher(
      String host,
      String index,
      String query,
      String scrollTimeout,
      int batchSize,
      String username,
      String password) {
    this.host = host.endsWith("/") ? host.substring(0, host.length() - 1) : host;
    this.index = index;
    this.query = query;
    this.scrollTimeout = scrollTimeout;
    this.batchSize = batchSize;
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
  public List<ElasticsearchDocument> fetch() {
    try {
      if (exhausted) {
        return List.of();
      }

      if (scrollId == null) {
        return initialSearch();
      } else {
        return continueScroll();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException("Elasticsearch fetch interrupted", e);
    } catch (InputNotReadException e) {
      throw e;
    } catch (Exception e) {
      if (scrollId != null) {
        throw new InputNotReadException("reading the next page from Elasticsearch failed", e);
      }
      throw new RuntimeException("Failed to fetch from Elasticsearch", e);
    }
  }

  private List<ElasticsearchDocument> initialSearch() throws Exception {
    String bodyQuery = buildInitialBody();
    String url = host + "/" + index + "/_search?scroll=" + scrollTimeout;

    HttpRequest request = buildRequest(url, bodyQuery);
    HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

    if (response.statusCode() != 200) {
      throw new RuntimeException(
          "Elasticsearch initial search failed with status "
              + response.statusCode()
              + ": "
              + response.body());
    }

    return parseScrollResponse(response.body());
  }

  private List<ElasticsearchDocument> continueScroll() throws Exception {
    var bodyNode = OBJECT_MAPPER.createObjectNode();
    bodyNode.put("scroll", scrollTimeout);
    bodyNode.put("scroll_id", scrollId);
    String url = host + "/_search/scroll";

    HttpRequest request = buildRequest(url, OBJECT_MAPPER.writeValueAsString(bodyNode));
    HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

    if (response.statusCode() != 200) {
      throw new InputNotReadException(
          response.statusCode() == 404
              ? "Elasticsearch no longer holds the search, which it keeps open for "
                  + scrollTimeout
                  + " between pages (scrollTimeout)"
              : "Elasticsearch answered with HTTP " + response.statusCode(),
          new IOException(
              "Elasticsearch scroll failed with status "
                  + response.statusCode()
                  + ": "
                  + response.body()));
    }

    return parseScrollResponse(response.body());
  }

  private final class InputNotReadException extends RuntimeException {
    InputNotReadException(String reason, Exception cause) {
      super("Not all input was read (documents read: " + documentsRead + "): " + reason, cause);
    }
  }

  private HttpRequest buildRequest(String url, String body) {
    HttpRequest.Builder builder =
        HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
            .timeout(Duration.ofSeconds(60));

    if (authHeader != null) {
      builder.header("Authorization", authHeader);
    }

    return builder.build();
  }

  @SuppressWarnings("unchecked")
  private List<ElasticsearchDocument> parseScrollResponse(String body) throws IOException {
    ParsedResponse response = readResponse(body);
    JsonNode root = response.root();

    JsonNode scrollIdNode = root.get("_scroll_id");
    if (scrollIdNode != null) {
      scrollId = scrollIdNode.asText();
    }

    failIfIncomplete(root);

    JsonNode hitsNode = root.path("hits").path("hits");
    if (hitsNode.isEmpty()) {
      exhausted = true;
      clearScroll();
      return List.of();
    }

    List<ElasticsearchDocument> docs = new ArrayList<>();
    for (JsonNode hit : hitsNode) {
      String id = hit.path("_id").asText();
      String docIndex = hit.path("_index").asText();
      JsonNode sourceNode = hit.path("_source");
      Map<String, Object> source =
          sourceNode.isObject()
              ? OBJECT_MAPPER.convertValue(sourceNode, Map.class)
              : new LinkedHashMap<>();
      docs.add(
          new ElasticsearchDocument(
              id, docIndex, source, response.sourceSizes().getOrDefault(hit, 0L)));
    }

    documentsRead += docs.size();
    log.debug("Fetched {} documents from Elasticsearch scroll", docs.size());
    return docs;
  }

  /** Elasticsearch answers 200 with what it has when it could not search everything. */
  private void failIfIncomplete(JsonNode root) {
    if (root.path("_shards").path("failed").asInt() > 0) {
      throw new InputNotReadException(
          "Elasticsearch left out the documents of some shards",
          new IOException("Shard failures: " + root.path("_shards")));
    }
    if (root.path("timed_out").asBoolean()) {
      throw new InputNotReadException("the search timed out in Elasticsearch", null);
    }
    int skippedClusters = root.path("_clusters").path("skipped").asInt();
    if (skippedClusters > 0) {
      throw new InputNotReadException(
          "Elasticsearch skipped " + skippedClusters + " remote cluster(s)",
          new IOException("Clusters: " + root.path("_clusters")));
    }
    if (!root.path("hits").path("hits").isArray()) {
      throw new InputNotReadException("Elasticsearch answered without a list of documents", null);
    }
  }

  record ParsedResponse(JsonNode root, Map<JsonNode, Long> sourceSizes) {}

  private enum Level {
    ROOT,
    HITS,
    HIT
  }

  /**
   * Builds the same tree as {@code OBJECT_MAPPER.readTree(body)} and records, for each object in
   * {@code hits.hits}, the UTF-8 length of its {@code _source} as it appears in the body.
   */
  static ParsedResponse readResponse(String body) throws IOException {
    Map<JsonNode, Long> sourceSizes = new IdentityHashMap<>();
    try (JsonParser parser = OBJECT_MAPPER.getFactory().createParser(body)) {
      if (parser.nextToken() != JsonToken.START_OBJECT) {
        return new ParsedResponse(OBJECT_MAPPER.readTree(body), sourceSizes);
      }
      ObjectNode root = readObject(parser, Level.ROOT, body, sourceSizes);
      if (parser.nextToken() != null) {
        // readTree fails on the trailing content with today's error
        return new ParsedResponse(OBJECT_MAPPER.readTree(body), Map.of());
      }
      return new ParsedResponse(root, sourceSizes);
    }
  }

  private static ObjectNode readObject(
      JsonParser parser, Level level, String body, Map<JsonNode, Long> sourceSizes)
      throws IOException {
    ObjectNode node = OBJECT_MAPPER.createObjectNode();
    while (parser.nextToken() == JsonToken.FIELD_NAME) {
      String name = parser.currentName();
      JsonToken token = parser.nextToken();
      if (level == Level.ROOT && name.equals("hits") && token == JsonToken.START_OBJECT) {
        node.set(name, readObject(parser, Level.HITS, body, sourceSizes));
      } else if (level == Level.HITS && name.equals("hits") && token == JsonToken.START_ARRAY) {
        node.set(name, readHitArray(parser, body, sourceSizes));
      } else {
        int start = (int) parser.currentTokenLocation().getCharOffset();
        node.set(name, VALUE_READER.readTree(parser));
        if (level == Level.HIT && name.equals("_source")) {
          int end = (int) parser.currentLocation().getCharOffset();
          sourceSizes.put(node, utf8Length(body, start, end));
        }
      }
    }
    return node;
  }

  private static long utf8Length(String s, int start, int end) {
    long length = 0;
    for (int i = start; i < end; i++) {
      char c = s.charAt(i);
      if (c < 0x80) {
        length += 1;
      } else if (c < 0x800) {
        length += 2;
      } else if (Character.isHighSurrogate(c)
          && i + 1 < end
          && Character.isLowSurrogate(s.charAt(i + 1))) {
        length += 4;
        i++;
      } else {
        length += 3;
      }
    }
    return length;
  }

  private static ArrayNode readHitArray(
      JsonParser parser, String body, Map<JsonNode, Long> sourceSizes) throws IOException {
    ArrayNode hits = OBJECT_MAPPER.createArrayNode();
    while (parser.nextToken() != JsonToken.END_ARRAY) {
      hits.add(
          parser.currentToken() == JsonToken.START_OBJECT
              ? readObject(parser, Level.HIT, body, sourceSizes)
              : VALUE_READER.readTree(parser));
    }
    return hits;
  }

  private void clearScroll() {
    if (scrollId == null) {
      return;
    }
    try {
      var bodyNode = OBJECT_MAPPER.createObjectNode();
      bodyNode.putArray("scroll_id").add(scrollId);
      String bodyJson = OBJECT_MAPPER.writeValueAsString(bodyNode);
      HttpRequest.Builder builder =
          HttpRequest.newBuilder()
              .uri(URI.create(host + "/_search/scroll"))
              .header("Content-Type", "application/json")
              .method(
                  "DELETE", HttpRequest.BodyPublishers.ofString(bodyJson, StandardCharsets.UTF_8))
              .timeout(Duration.ofSeconds(10));
      if (authHeader != null) {
        builder.header("Authorization", authHeader);
      }
      httpClient.send(builder.build(), HttpResponse.BodyHandlers.discarding());
    } catch (Exception e) {
      log.warn("Failed to clear Elasticsearch scroll context", e);
    }
  }

  private String buildInitialBody() throws IOException {
    var body = OBJECT_MAPPER.createObjectNode();
    body.put("size", batchSize);
    if (StringUtils.isNotBlank(query)) {
      body.set("query", OBJECT_MAPPER.readTree(query));
    } else {
      body.putObject("query").putObject("match_all");
    }
    return OBJECT_MAPPER.writeValueAsString(body);
  }

  @Override
  public boolean isExhausted() {
    return exhausted;
  }

  @Override
  public CommitStrategy commitStrategy() {
    return NoCommitStrategy.INSTANCE;
  }

  @Override
  public void close() throws IOException {
    clearScroll();
  }
}
