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

import static io.fleak.zephflow.lib.utils.JsonUtils.fromJsonString;

import io.fleak.zephflow.lib.serdes.decode.DecodeLimits;
import io.fleak.zephflow.lib.serdes.decode.DecodeOutcome;
import io.fleak.zephflow.lib.serdes.decode.RandomAccessInput;
import io.fleak.zephflow.lib.serdes.decode.internal.DecodeFlags;
import io.fleak.zephflow.lib.serdes.decode.parquet.ParquetFormat;
import io.fleak.zephflow.runner.FakeDestination.Request;
import io.fleak.zephflow.runner.FakeDestination.Response;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The workspace is a fake: files put in the volume become rows only when a COPY INTO names them.
 */
class DatabricksSinkCrashTest extends SinkCrashTestSupport {

  private static final String FILES = "/api/2.0/fs/files";
  private static final Pattern COPY_SOURCE = Pattern.compile("FROM '([^']+)'");

  private final Map<String, byte[]> volume = new ConcurrentHashMap<>();
  private final Queue<String> rows = new ConcurrentLinkedQueue<>();
  private volatile boolean down;
  private FakeDestination workspace;

  @BeforeEach
  void startWorkspace() throws Exception {
    workspace = new FakeDestination(this::answer);
  }

  @AfterEach
  void stopWorkspace() {
    workspace.close();
  }

  @Test
  void recordsHeldByAKilledWorkerAreDeliveredAfterARestart() throws Exception {
    down = true;
    produce(0, RECORDS);
    crashWithRecordsHeld(startWorker(), 0, 0, () -> down = false);
    awaitEveryRecordDelivered(startWorker());
  }

  private Process startWorker() throws Exception {
    return startWorker(
        "databrickssink",
        Map.of(
            "databricksCredentialId",
            CREDENTIAL,
            "volumePath",
            "/Volumes/main/test/staging",
            "tableName",
            "main.test.events",
            "warehouseId",
            "warehouse",
            "avroSchema",
            Map.of(
                "type",
                "record",
                "name",
                "Event",
                "fields",
                List.of(Map.of("name", "id", "type", List.of("null", "string"))))),
        Map.of("host", workspace.url(), "clientId", "client", "clientSecret", "test-secret"));
  }

  @Override
  Collection<String> delivered() {
    return rows;
  }

  private Response answer(Request request) throws IOException {
    String path = request.path();
    if (path.equals("/oidc/.well-known/oauth-authorization-server")) {
      return new Response(
          200,
          """
          {"authorization_endpoint": "%1$s/oidc/v1/authorize", "token_endpoint": "%1$s/oidc/v1/token"}
          """
              .formatted(workspace.url()));
    }
    if (path.equals("/oidc/v1/token")) {
      return new Response(
          200, "{\"access_token\": \"token\", \"token_type\": \"Bearer\", \"expires_in\": 3600}");
    }
    if (path.startsWith("/api/2.1/unity-catalog/tables/")) {
      return new Response(
          200,
          """
          {"full_name": "main.test.events", "columns": [{"name": "id", "type_name": "STRING",
           "type_text": "string", "nullable": true, "position": 0,
           "type_json": "{\\"name\\":\\"id\\",\\"type\\":\\"string\\",\\"nullable\\":true,\\"metadata\\":{}}"}]}
          """);
    }
    if (path.startsWith(FILES)) {
      if (down) {
        return new Response(
            503, "{\"error_code\": \"TEMPORARILY_UNAVAILABLE\", \"message\": \"unavailable\"}");
      }
      if (request.method().equals("PUT")) {
        volume.put(path.substring(FILES.length()), request.body());
      }
      return new Response(204, "");
    }
    if (path.startsWith("/api/2.0/sql/statements")) {
      copyInto((String) fromJsonString(request.text(), Map.class).get("statement"));
      return new Response(200, "{\"statement_id\": \"1\", \"status\": {\"state\": \"SUCCEEDED\"}}");
    }
    return new Response(200, "{}");
  }

  private void copyInto(String statement) throws IOException {
    if (statement.contains("VALIDATE")) {
      return;
    }
    Matcher source = COPY_SOURCE.matcher(statement);
    if (!source.find()) {
      throw new IOException("not a COPY INTO: " + statement);
    }
    String directory = source.group(1).substring(0, source.group(1).lastIndexOf('/') + 1);
    for (Map.Entry<String, byte[]> file : volume.entrySet()) {
      if (file.getKey().startsWith(directory)) {
        load(file.getValue());
      }
    }
  }

  private void load(byte[] parquet) throws IOException {
    RandomAccessInput input =
        new RandomAccessInput() {
          @Override
          public long length() {
            return parquet.length;
          }

          @Override
          public InputStream read(long offset, long length) {
            return new ByteArrayInputStream(parquet, (int) offset, (int) length);
          }
        };
    try (ParquetFormat file = new ParquetFormat(input, DecodeLimits.UNLIMITED, new DecodeFlags())) {
      DecodeOutcome outcome;
      while ((outcome = file.next()) != null) {
        rows.add((String) ((DecodeOutcome.Decoded) outcome).record().unwrap().get("id"));
      }
    }
  }
}
