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

import static io.fleak.zephflow.lib.TestUtils.causeChainMessages;
import static io.fleak.zephflow.lib.serdes.encode.EncodeTestSupport.format;
import static org.junit.jupiter.api.Assertions.*;

import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.serdes.encode.EncodeTestSupport;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SplunkHecSinkConfigValidatorTest {

  static final JobContext TEST_JOB_CONTEXT =
      JobContext.builder()
          .metricTags(TestUtils.JOB_CONTEXT.getMetricTags())
          .otherProperties(
              new HashMap<>(Map.of("hec_token", new HashMap<>(Map.of("key", "abcd-1234")))))
          .build();

  private final SplunkHecSinkConfigValidator validator = new SplunkHecSinkConfigValidator();

  private SplunkHecSinkDto.Config validConfig() {
    return SplunkHecSinkDto.Config.builder()
        .hecUrl("https://splunk:8088/services/collector/event")
        .credentialId("hec_token")
        .index("security_logs")
        .sourcetype("paloalto:traffic")
        .encoding(format("{\"type\":\"json\",\"mode\":\"object\"}"))
        .build();
  }

  @Test
  void validateConfig_minimalValid() {
    SplunkHecSinkDto.Config c =
        SplunkHecSinkDto.Config.builder()
            .hecUrl("https://splunk:8088/services/collector/event")
            .credentialId("hec_token")
            .encoding(format("{\"type\":\"json\",\"mode\":\"object\"}"))
            .build();
    assertDoesNotThrow(() -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_fullyPopulatedValid() {
    assertDoesNotThrow(() -> validator.validateConfig(validConfig(), "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_blankHecUrl() {
    SplunkHecSinkDto.Config c = validConfig();
    c.setHecUrl("");
    assertThrows(
        IllegalArgumentException.class,
        () -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_malformedHecUrl() {
    SplunkHecSinkDto.Config c = validConfig();
    c.setHecUrl("not a url");
    assertThrows(
        IllegalArgumentException.class,
        () -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_nonHttpScheme() {
    SplunkHecSinkDto.Config c = validConfig();
    c.setHecUrl("ftp://splunk:8088/services/collector/event");
    assertThrows(
        IllegalArgumentException.class,
        () -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_blankCredentialId() {
    SplunkHecSinkDto.Config c = validConfig();
    c.setCredentialId("");
    assertThrows(
        IllegalArgumentException.class,
        () -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_batchSizeZero() {
    SplunkHecSinkDto.Config c = validConfig();
    c.setBatchSize(0);
    assertThrows(
        IllegalArgumentException.class,
        () -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_storeAndForwardNeedsPositiveLimits() {
    SplunkHecSinkDto.Config noBytes = validConfig();
    noBytes.setStoreAndForwardEnabled(true);
    noBytes.setLocalStoreMaxBytes(0);
    SplunkHecSinkDto.Config noInterval = validConfig();
    noInterval.setStoreAndForwardEnabled(true);
    noInterval.setForwardRetryIntervalMillis(0);
    SplunkHecSinkDto.Config storeOff = validConfig();
    storeOff.setLocalStoreMaxBytes(0);
    storeOff.setForwardRetryIntervalMillis(0);

    assertThrows(
        IllegalArgumentException.class,
        () -> validator.validateConfig(noBytes, "node", TEST_JOB_CONTEXT));
    assertThrows(
        IllegalArgumentException.class,
        () -> validator.validateConfig(noInterval, "node", TEST_JOB_CONTEXT));
    assertDoesNotThrow(() -> validator.validateConfig(storeOff, "node", TEST_JOB_CONTEXT));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "/services/collector/raw",
        "/services/collector/raw/1.0",
        "/services/collector/raw/",
        "/splunk/services/collector/raw",
        "/services/collector/ack",
        "/services/collector/health",
        "/services/collector/health/1.0",
        "/services/collector/mint",
        "/services/collector/s2s"
      })
  void validateConfig_nonEventHecEndpoint_rejectedWithoutTheUrl(String path) {
    SplunkHecSinkDto.Config c = validConfig();
    c.setHecUrl("https://user:s3cr3t-sentinel@splunk:8088" + path);

    Exception e =
        assertThrows(
            IllegalArgumentException.class,
            () -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));

    String messages = String.join("\n", causeChainMessages(e));
    assertTrue(messages.contains("/services/collector/event"), messages);
    assertFalse(messages.contains("s3cr3t-sentinel"), messages);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "",
        "/services/collector",
        "/services/collector/event",
        "/services/collector/event/1.0",
        "/services/collector/event?auto_extract_timestamp=true",
        "/splunk/services/collector/event",
        "/proxy/raw"
      })
  void validateConfig_eventEndpointOrProxyPath_isValid(String pathAndQuery) {
    SplunkHecSinkDto.Config c = validConfig();
    c.setHecUrl("https://splunk:8088" + pathAndQuery);
    assertDoesNotThrow(() -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_flushIntervalMillis() {
    SplunkHecSinkDto.Config c = validConfig();
    assertEquals(10_000L, c.getFlushIntervalMillis());
    for (Long valid : new Long[] {null, 1L, 1_000L}) {
      c.setFlushIntervalMillis(valid);
      assertDoesNotThrow(() -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
    }
    c.setFlushIntervalMillis(0L);
    assertThrows(
        IllegalArgumentException.class,
        () -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_batchSizeOne_isValid() {
    SplunkHecSinkDto.Config c = validConfig();
    c.setBatchSize(1);
    assertDoesNotThrow(() -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_jsonObjectEncodingValid() {
    SplunkHecSinkDto.Config c = validConfig();
    c.setEncoding(EncodeTestSupport.format("{\"type\":\"json\",\"mode\":\"object\"}"));
    assertDoesNotThrow(() -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_csvWithDuplicateColumns() {
    SplunkHecSinkDto.Config c = validConfig();
    c.setEncoding(format("{\"type\":\"csv\",\"header\":false,\"columns\":[\"time\",\"time\"]}"));
    assertThrows(
        IllegalArgumentException.class,
        () -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_kvWithDuplicateFields() {
    SplunkHecSinkDto.Config c = validConfig();
    c.setEncoding(format("{\"type\":\"kv\",\"fields\":[\"src_ip\",\" src_ip\"]}"));
    assertThrows(
        IllegalArgumentException.class,
        () -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_kvWithInvalidDelimiter() {
    SplunkHecSinkDto.Config c = validConfig();
    c.setEncoding(format("{\"type\":\"kv\",\"pairDelimiter\":\"=\"}"));
    assertThrows(
        IllegalArgumentException.class,
        () -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_unsupportedEncodingRejected() {
    SplunkHecSinkDto.Config c = validConfig();
    c.setEncoding(EncodeTestSupport.format("{\"type\":\"json\",\"mode\":\"lines\"}"));
    assertThrows(
        IllegalArgumentException.class,
        () -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
  }

  @Test
  void validateConfig_encodingAlone() {
    for (String formatJson :
        List.of(
            "{\"type\":\"json\",\"mode\":\"object\"}",
            "{\"type\":\"csv\",\"header\":false,\"columns\":[\"a\",\"b\"]}",
            "{\"type\":\"kv\",\"fields\":[\"a\"],\"pairDelimiter\":\"|\"}",
            "{\"type\":\"text\",\"framing\":{\"type\":\"line\"}}",
            "{\"type\":\"text\",\"framing\":{\"type\":\"multiline\",\"startPattern\":\"^<Event\"}}",
            "{\"type\":\"text\",\"charset\":\"UTF-8\",\"framing\":{\"type\":\"whole\"}}")) {
      SplunkHecSinkDto.Config c = validConfig();
      c.setEncoding(format(formatJson));
      assertDoesNotThrow(() -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT), formatJson);
    }
  }

  @Test
  void validateConfig_encodingCsvWithHeader() {
    SplunkHecSinkDto.Config c = validConfig();
    c.setEncoding(format("{\"type\":\"csv\",\"columns\":[\"a\",\"b\"]}"));
    assertEquals("splunkhecsink writes csv only with header false and columns set", refusal(c));
  }

  @Test
  void validateConfig_textNeedsFramingAndUtf8() {
    SplunkHecSinkDto.Config noFraming = validConfig();
    noFraming.setEncoding(format("{\"type\":\"text\"}"));
    SplunkHecSinkDto.Config utf16 = validConfig();
    utf16.setEncoding(
        format("{\"type\":\"text\",\"charset\":\"UTF-16\",\"framing\":{\"type\":\"line\"}}"));
    assertEquals(
        List.of(
            "splunkhecsink: text format needs a framing: line, multiline or whole",
            "splunkhecsink: text option charset UTF-16 cannot be used when writing; text is"
                + " written as UTF-8"),
        List.of(refusal(noFraming), refusal(utf16)));
  }

  @Test
  void validateConfig_missingEncoding_rejected() {
    SplunkHecSinkDto.Config c = validConfig();
    c.setEncoding(null);
    assertEquals("splunkhecsink: encoding is required", refusal(c));
  }

  private String refusal(SplunkHecSinkDto.Config c) {
    return assertThrows(
            IllegalArgumentException.class,
            () -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT))
        .getMessage();
  }

  @Test
  void validateConfig_malformedHecUrlKeepsTheUrlOutOfTheMessage() {
    SplunkHecSinkDto.Config c = validConfig();
    c.setHecUrl("https://user:s3cr3t-sentinel@splunk:8088/services/collector event");
    IllegalArgumentException failure =
        assertThrows(
            IllegalArgumentException.class,
            () -> validator.validateConfig(c, "node", TEST_JOB_CONTEXT));
    assertEquals(
        List.of("hecUrl is not a valid URI", "hecUrl is not a valid URI"),
        causeChainMessages(failure));
  }
}
