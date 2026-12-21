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
package io.fleak.zephflow.lib.serdes.decode;

import static io.fleak.zephflow.lib.serdes.decode.AutoFormatTest.decoder;
import static org.junit.jupiter.api.Assertions.*;

import io.fleak.zephflow.lib.serdes.decode.auto.AutoFormatCursor;
import io.fleak.zephflow.lib.serdes.decode.auto.FormatRecord;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class CefBudgetAutoFormatTest {
  @Test
  void continuesCefValidationBeyondRecognitionBudgetWithoutSwallowingNextLog() throws Exception {
    String first = "Nov 23 10:00:00 host app: first";
    String large =
        "2026-11-03T10:11:12Z h CEF:0|v|p|1|id|n|5|msg=x: y,\""
            + "a".repeat(4 * 1024 * 1024 + 64 * 1024);
    String last = "Nov 23 10:00:02 host app: next";
    var limits = new DecodeLimits(1024 * 1024, 4 * 1024 * 1024);
    for (String separator : List.of("\n", "\r\n", "\r")) {
      for (String prefix : List.of("", first + separator)) {
        for (String ending : List.of("", separator)) {
          byte[] input =
              (prefix + large + separator + last + ending).getBytes(StandardCharsets.UTF_8);
          try (var cursor =
              decoder(AutoFormatCursor.Unit.FILE).open(ByteInput.ofBytes(input), limits)) {
            long index = 1;
            if (!prefix.isEmpty()) {
              var decoded = assertInstanceOf(DecodeOutcome.Decoded.class, cursor.next());
              assertEquals(index++, decoded.recordIndex());
              assertEquals(first, FormatRecord.text(decoded.record()));
              assertEquals(new RawSpan(0, first.length()), decoded.span());
            }
            var oversized = assertInstanceOf(DecodeOutcome.Oversized.class, cursor.next());
            assertEquals(index++, oversized.recordIndex());
            assertEquals(LimitKind.MAX_RECORD_BYTES, oversized.limit());
            assertEquals(new RawSpan(prefix.length(), large.length()), oversized.span());
            var decoded = assertInstanceOf(DecodeOutcome.Decoded.class, cursor.next());
            assertEquals(index, decoded.recordIndex());
            assertEquals(last, FormatRecord.text(decoded.record()));
            assertEquals(
                new RawSpan(prefix.length() + large.length() + separator.length(), last.length()),
                decoded.span());
            assertNull(cursor.next());
            assertEquals(input.length, cursor.normalizedEndOffset());
          }
        }
      }
    }
  }

  @Test
  void rejectedLargeCefStillEnforcesTheDocumentBudgetOnReplay() throws Exception {
    String text =
        "2026-11-03T10:11:12Z h CEF:0|v|p|1|id|n|5|msg=x: y,\""
            + "a".repeat(4 * 1024 * 1024 + 64 * 1024)
            + "\\\nNov 23 10:00:02 host app: next\n";
    var limits = new DecodeLimits(1024 * 1024, 4 * 1024 * 1024);
    try (var cursor =
        decoder(AutoFormatCursor.Unit.FILE)
            .open(ByteInput.ofBytes(text.getBytes(StandardCharsets.UTF_8)), limits)) {
      var oversized = assertInstanceOf(DecodeOutcome.Oversized.class, cursor.next());
      assertEquals(1, oversized.recordIndex());
      assertEquals(LimitKind.MAX_DOCUMENT_BYTES, oversized.limit());
      assertEquals(limits.maxDocumentBytes(), oversized.limitValue());
      assertNull(cursor.next());
    }
  }
}
