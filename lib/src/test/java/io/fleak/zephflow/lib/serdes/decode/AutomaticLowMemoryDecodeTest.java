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

import static io.fleak.zephflow.lib.serdes.decode.LowMemoryDecodeTest.*;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("lowMemory")
class AutomaticLowMemoryDecodeTest {
  @BeforeAll
  static void checkHeap() {
    heapIsSmallerThanTheInputs();
  }

  @Test
  void automaticSyslogFileFarLargerThanTheHeap() {
    assertSyslogFile(STREAM_BYTES);
  }

  @Test
  void automaticOversizedSyslogKeepsTheNextRecord() {
    assertOversizedSyslog(STREAM_BYTES);
  }

  @Test
  void automaticCefValidationBeyondBudgetDoesNotRetainTheBody() {
    assertCefBody(STREAM_BYTES);
  }

  @Test
  void automaticStructuredCefDoesNotRetainAllIdentifiers() {
    assertStructuredCef(IDENTIFIER_BYTES);
  }
}
