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
package io.fleak.zephflow.lib.serdes.decode.auto;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.fasterxml.jackson.databind.JsonNode;
import io.fleak.zephflow.lib.utils.JsonUtils;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class SyslogRecognitionTest {
  // Deliberately malformed regression probes, not collected examples of syslog formats.
  @ParameterizedTest
  @ValueSource(
      strings = {
        "<34>1 Feb 30 22:14:15 host app 123 ID - message",
        "<34>1 Oct 11 22:14 host app 123 ID - message",
        "<34>1 Nov 03 2026 10:11:12 2026 host app 123 ID - message",
        "2026-11-03T10:11:12Z : arbitrary text"
      })
  void rejectsMalformedHeaderProbes(String text) {
    assertNull(LogRecognition.syslog(text));
    var format = FormatRecord.format(FormatDetector.classify(text));
    assertNotEquals(DetectedFormat.SYSLOG_PLAIN, format);
    assertNotEquals(DetectedFormat.SYSLOG_CEF, format);
  }

  @ParameterizedTest(name = "{index}: {2}")
  @MethodSource("sourceHeaders")
  void recognizesOriginalHeaderStructures(String text, String expectedFormat, String source) {
    var record = FormatDetector.classify(text);
    assertEquals(expectedFormat, FormatRecord.format(record).id(), source);
    assertEquals(text, FormatRecord.text(record), source);
    if (expectedFormat.equals("syslog_cef")) {
      var header = LogRecognition.syslog(text);
      assertNotNull(header, source);
      assertEquals(text.indexOf("CEF:"), header.bodyStart(), source);
    }
  }

  @ParameterizedTest(name = "{index}: {2}")
  @MethodSource("sourceHeaderVariants")
  void recognizesOriginalHeadersWithoutRequiringAdditionalFields(
      String text, String expectedFormat, String source) {
    var record = FormatDetector.classify(text);
    assertEquals(expectedFormat, FormatRecord.format(record).id(), source);
    assertEquals(text, FormatRecord.text(record), source);
  }

  @ParameterizedTest
  @ValueSource(strings = {"Linux_2k.log", "Mac_2k.log", "OpenSSH_2k.log"})
  void recognizesEveryCollectedLogWithoutChangingItsText(String resource) throws IOException {
    try (var input =
        SyslogRecognitionTest.class.getResourceAsStream("/serdes/syslog/" + resource)) {
      assertNotNull(input);
      try (var reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8))) {
        int records = 0;
        for (String text; (text = reader.readLine()) != null; ) {
          var record = FormatDetector.classify(text);
          String source = resource + ":" + (++records);
          assertEquals(DetectedFormat.SYSLOG_PLAIN, FormatRecord.format(record), source);
          assertEquals(text, FormatRecord.text(record), source);
        }
        assertEquals(2000, records);
      }
    }
  }

  @Test
  void doesNotInferSyslogFromProducerPayloadFields() throws IOException {
    JsonNode controls = cases("payload-controls.json");
    assertEquals(38, controls.size());
    for (JsonNode control : controls) assertNotSyslog(control);
  }

  @Test
  void originalCefInputsKeepTheExistingExtensionValidation() throws IOException {
    try (var input =
        getClass().getResourceAsStream("/serdes/syslog/citrix_netscaler_waf-54527f7b08.log")) {
      assertNotNull(input);
      try (var reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8))) {
        int records = 0;
        for (String text; (text = reader.readLine()) != null; ) {
          records++;
          // Source line 2 has unescaped '=' characters inside the request URL.
          DetectedFormat expected =
              records == 2 ? DetectedFormat.SYSLOG_PLAIN : DetectedFormat.SYSLOG_CEF;
          var classified = FormatDetector.classify(text);
          assertEquals(expected, FormatRecord.format(classified), "source line " + records);
          assertEquals(text, FormatRecord.text(classified));
          var header = LogRecognition.syslog(text);
          assertNotNull(header);
          assertEquals(text.indexOf("CEF:"), header.bodyStart());
        }
        assertEquals(10, records);
      }
    }
  }

  @Test
  void originalForwardedMessagesResolveTheInnermostBodyBoundary() throws IOException {
    int checked = 0;
    for (JsonNode entry : cases("structural-cases.json")) {
      String text = entry.path("text").asText();
      if (text.startsWith("Feb  8 04:00:48")) {
        assertEquals(text.indexOf("list 177 denied"), LogRecognition.syslog(text).bodyStart());
        checked++;
      } else if (text.startsWith("<190>3132517:")) {
        assertEquals(text.indexOf("Test header format"), LogRecognition.syslog(text).bodyStart());
        checked++;
      }
    }
    assertEquals(2, checked);
  }

  @Test
  void doesNotReclassifyOtherFormatsAsSyslog() throws IOException {
    try (var input =
        SyslogRecognitionTest.class.getResourceAsStream(
            "/serdes/syslog/other-format-controls.jsonl")) {
      assertNotNull(input);
      try (var reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8))) {
        int records = 0;
        for (String line; (line = reader.readLine()) != null; ) {
          assertNotSyslog(JsonUtils.OBJECT_MAPPER.readTree(line));
          records++;
        }
        assertEquals(228, records);
      }
    }
  }

  @Test
  void recognizesOriginalUpstreamTimestampTokensAndTheirBoundaries() throws IOException {
    JsonNode tokens = cases("timestamp-tokens.json");
    assertEquals(2, tokens.size());
    for (JsonNode token : tokens) {
      String text = token.path("text").asText();
      var timestamp = LogRecognition.timestamp(text, 0);
      assertNotNull(timestamp, text);
      assertEquals(text.stripTrailing().length(), timestamp.end(), text);
    }
  }

  @Test
  void distinguishesOriginalStructuredDataBoundariesFromUnterminatedBlocks() throws IOException {
    JsonNode tokens = cases("structured-data-tokens.json");
    assertEquals(8, tokens.size());
    for (JsonNode token : tokens) {
      String text = token.path("text").asText();
      var boundary = LogRecognition.structuredBody(text, 0);
      if (token.path("expected").asText().equals("invalid")) {
        assertNull(boundary, text);
      } else {
        assertNotNull(boundary, text);
        assertEquals(
            token.path("expected").asText().equals("canonical") ? text.length() : -1,
            boundary.bodyStart(),
            text);
      }
    }
  }

  private static void assertNotSyslog(JsonNode control) {
    String text = control.path("text").asText();
    String source = control.path("file").asText() + ":" + control.path("line").asText();
    var record = FormatDetector.classify(text);
    assertNotEquals(DetectedFormat.SYSLOG_PLAIN, FormatRecord.format(record), source);
    assertNotEquals(DetectedFormat.SYSLOG_CEF, FormatRecord.format(record), source);
    assertEquals(text, FormatRecord.text(record), source);
  }

  static Stream<Arguments> sourceHeaders() throws IOException {
    return sourceCases("structural-cases.json");
  }

  static Stream<Arguments> sourceHeaderVariants() throws IOException {
    return sourceCases("header-variant-cases.json");
  }

  private static Stream<Arguments> sourceCases(String resource) throws IOException {
    JsonNode cases = cases(resource);
    return StreamSupport.stream(cases.spliterator(), false)
        .map(
            entry ->
                Arguments.of(
                    entry.path("text").asText(),
                    entry.path("expected").asText(),
                    entry.path("file").asText() + ":" + entry.path("line").asText()));
  }

  private static JsonNode cases(String resource) throws IOException {
    try (var input =
        SyslogRecognitionTest.class.getResourceAsStream("/serdes/syslog/" + resource)) {
      assertNotNull(input);
      return JsonUtils.OBJECT_MAPPER.readTree(input);
    }
  }
}
