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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.fasterxml.jackson.databind.JsonNode;
import io.fleak.zephflow.lib.serdes.decode.DecodeLimits;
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
  @Test
  void structuredIdentitiesKeepDuplicateRejectionAcrossSpilledRuns() {
    String header = "2026-11-03T10:11:12Z h CEF:0|v|p|1|id|n|5|msg=a b c ";
    for (int count : new int[] {4095, 4096, 4097, 8193, 20000}) {
      for (String duplicate : new String[] {"", "[id0]", "[id4095]"}) {
        if (count == 4095 && duplicate.equals("[id4095]")) continue;
        try (var prefix = new SyslogPrefix(new DecodeLimits(128, 256), false)) {
          for (int index = 0; index < header.length(); index++) prefix.accept(header.charAt(index));
          for (int index = 0; index < count; index++) {
            String block = "[id" + index + "]";
            for (int character = 0; character < block.length(); character++) {
              prefix.accept(block.charAt(character));
            }
          }
          for (int index = 0; index < duplicate.length(); index++) {
            prefix.accept(duplicate.charAt(index));
          }
          assertEquals(
              duplicate.isEmpty()
                  ? LogRecognition.PrefixStatus.MATCH
                  : LogRecognition.PrefixStatus.NO_MATCH,
              prefix.finish(),
              count + " identities with suffix " + duplicate);
        }
      }
    }
  }

  @Test
  void malformedAndIncompleteUtf8PrefixesAreNotBlankLines() {
    for (byte[] bytes :
        new byte[][] {
          {(byte) 0xff},
          {(byte) 0xe2, (byte) 0x82},
          {(byte) 0xef, (byte) 0xbb, (byte) 0xbf, (byte) 0xff}
        }) {
      var prefix = new SyslogPrefix(new DecodeLimits(1024, 4096), true);
      for (byte value : bytes) prefix.accept(value & 255);
      assertFalse(prefix.blank());
      assertEquals(LogRecognition.PrefixStatus.NO_MATCH, prefix.finish());
    }
  }

  @ParameterizedTest(name = "{index}: {2}")
  @MethodSource({"sourceHeaders", "sourceHeaderVariants"})
  void prefixDecisionsPreserveCollectedHeaderContracts(
      String text, String expectedFormat, String source) {
    boolean syslog = expectedFormat.startsWith("syslog_");
    for (int end = 0; end <= text.length(); end++) {
      assertNotEquals(
          syslog ? LogRecognition.PrefixStatus.NO_MATCH : LogRecognition.PrefixStatus.MATCH,
          LogRecognition.prefix(text.substring(0, end), false).status(),
          source + " at character " + end);
    }
    byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
    var prefix = new SyslogPrefix(new DecodeLimits(1024 * 1024, 4 * 1024 * 1024), false);
    for (int position = 0; position < bytes.length; position++) {
      prefix.accept(bytes[position] & 255);
      assertNotEquals(
          syslog ? LogRecognition.PrefixStatus.NO_MATCH : LogRecognition.PrefixStatus.MATCH,
          prefix.status(),
          source + " at byte " + position);
    }
    assertEquals(
        syslog ? LogRecognition.PrefixStatus.MATCH : LogRecognition.PrefixStatus.NO_MATCH,
        prefix.finish(),
        source);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "2026-11-03T10:11:12Z h CEF:0|v|p|1|id|n|5|msg=x: y,\"abc\\",
        "2026-11-03T10:11:12Z CEF: CEF:bad",
        "2026-11-03T10:11:12Z h CEF:bad a b -x",
        "2026-11-03T10:11:12Z h CEF:0|v|p|1|id|n|5|msg=a b c [id][id]"
      })
  void doesNotAcceptInvalidCefOrOverrideEarlierStructuredFields(String text) {
    assertNull(LogRecognition.syslog(text));
    var prefix = new SyslogPrefix(new DecodeLimits(1024 * 1024, 4 * 1024 * 1024), false);
    for (byte value : text.getBytes(StandardCharsets.UTF_8)) {
      prefix.accept(value & 255);
      assertNotEquals(LogRecognition.PrefixStatus.MATCH, prefix.status());
    }
    assertEquals(LogRecognition.PrefixStatus.NO_MATCH, prefix.finish());
  }

  @ParameterizedTest
  @MethodSource("cefValidationCases")
  void streamingCefKeepsCompleteGrammarAndHeaderPrecedence(String cef, boolean expected) {
    assertEquals(expected, LogRecognition.cef(cef), cef);
    String text = "2026-11-03T10:11:12Z h " + cef;
    assertEquals(expected, LogRecognition.syslog(text) != null, text);
    for (int end = 0; end <= text.length(); end++) {
      var partial = LogRecognition.prefix(text.substring(0, end), false);
      assertNotEquals(
          expected ? LogRecognition.PrefixStatus.NO_MATCH : LogRecognition.PrefixStatus.MATCH,
          partial.status(),
          text + " at " + end);
      if (partial.continuation() != null) {
        for (int position = end; position < text.length(); position++) {
          partial.continuation().accept(text.charAt(position));
        }
        assertEquals(
            expected ? LogRecognition.PrefixStatus.MATCH : LogRecognition.PrefixStatus.NO_MATCH,
            partial.continuation().status(true),
            text + " from " + end);
      }
    }
  }

  static Stream<Arguments> cefValidationCases() {
    String header = "CEF:0|v|p|1|id|n|5|";
    return Stream.of(
        Arguments.of(header, true),
        Arguments.of(header + " \t\u2003", true),
        Arguments.of(header + "msg=żółć 😀", true),
        Arguments.of(header + "msg=one\\=two src=1.2.3.4", true),
        Arguments.of(header + "msg=one\\nsecond\\rthird\\\\", true),
        Arguments.of(header + "msg=x: y,\"abc", true),
        Arguments.of("CEF:12|v\\|x|p\\\\|1|id|n|VERY-HIGH|msg=a", true),
        Arguments.of("CEF:0||p|1|id|n|5|msg=a", false),
        Arguments.of("CEF:|v|p|1|id|n|5|msg=a", false),
        Arguments.of("CEF:0|v|p|1|id|n|11|msg=a", false),
        Arguments.of("CEF:0|v\\q|p|1|id|n|5|msg=a", false),
        Arguments.of(header + "\tmsg=a", false),
        Arguments.of(header + "msg=a=two", false),
        Arguments.of(header + "msg=a key=two=three", false),
        Arguments.of(header + "msg=a\\q", false),
        Arguments.of(header + "msg=a\\", false));
  }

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
