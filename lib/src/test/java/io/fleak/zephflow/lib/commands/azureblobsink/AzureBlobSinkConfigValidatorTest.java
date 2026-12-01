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
package io.fleak.zephflow.lib.commands.azureblobsink;

import static io.fleak.zephflow.lib.TestUtils.JOB_CONTEXT;
import static org.junit.jupiter.api.Assertions.*;

import io.fleak.zephflow.lib.commands.JsonConfigParser;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class AzureBlobSinkConfigValidatorTest {

  private static final Map<String, Object> JSON_LINES = Map.of("type", "json", "mode", "lines");

  private final AzureBlobSinkConfigValidator validator = new AzureBlobSinkConfigValidator();
  private final JsonConfigParser<AzureBlobSinkDto.Config> parser =
      new JsonConfigParser<>(AzureBlobSinkDto.Config.class);

  @Test
  void accountKeyConfigWithEncodingIsAccepted() {
    assertAccepted(config(Map.of("format", JSON_LINES)));
  }

  @Test
  void everyS3FormatIsAccepted() {
    for (Map<String, Object> format :
        List.<Map<String, Object>>of(
            JSON_LINES,
            Map.of("type", "json", "mode", "array"),
            Map.of("type", "csv"),
            Map.of(
                "type",
                "parquet",
                "schema",
                Map.of(
                    "type",
                    "record",
                    "name",
                    "Event",
                    "fields",
                    List.of(Map.of("name", "id", "type", "int")))))) {
      assertAccepted(config(Map.of("format", format)));
    }
  }

  @Test
  void missingEncodingIsRefused() {
    Map<String, Object> config = config(Map.of("format", JSON_LINES));
    config.remove("encoding");
    assertRefused(config, "azureblobsink: encoding is required");
  }

  @Test
  void jsonObjectIsRefusedBecauseABlobHoldsManyRecords() {
    assertRefused(
        config(Map.of("format", Map.of("type", "json", "mode", "object"))),
        "azureblobsink: json mode object holds exactly one record and azureblobsink writes many"
            + " records per unit; use mode array or lines");
  }

  @Test
  void entraIdNeedsTheAccountName() {
    Map<String, Object> config = config(Map.of("format", JSON_LINES));
    config.put("tenantId", "tenant-1");
    assertRefused(config, "accountName is required with tenantId");

    config.put("accountName", "fleakstorage");
    assertAccepted(config);
  }

  @Test
  void nonPositiveFlushIntervalIsRefused() {
    Map<String, Object> config = config(Map.of("format", JSON_LINES));
    config.put("flushIntervalMillis", 0);
    assertRefused(config, "flushIntervalMillis must be at least 1");
  }

  private static Map<String, Object> config(Map<String, Object> encoding) {
    Map<String, Object> config = new HashMap<>();
    config.put("containerName", "logs");
    config.put("credentialId", "credential_2");
    config.put("encoding", encoding);
    return config;
  }

  private void assertAccepted(Map<String, Object> configMap) {
    AzureBlobSinkDto.Config config = parser.parseConfig(configMap);
    assertDoesNotThrow(() -> validator.validateConfig(config, "node", JOB_CONTEXT));
  }

  private void assertRefused(Map<String, Object> configMap, String message) {
    AzureBlobSinkDto.Config config = parser.parseConfig(configMap);
    IllegalArgumentException failure =
        assertThrows(
            IllegalArgumentException.class,
            () -> validator.validateConfig(config, "node", JOB_CONTEXT));
    assertEquals(message, failure.getMessage());
  }
}
