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

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Original automatic framing inputs, isolated by the fullSizeLowMemoryTest task. */
@Tag("lowMemory")
class FullSizeLowMemoryDecodeTest {
  private static final long ORIGINAL_BYTES = 300L * 1024 * 1024;

  @Test
  void automaticSyslogFileFarLargerThanTheHeap() {
    LowMemoryDecodeTest.assertSyslogFile(ORIGINAL_BYTES);
  }

  @Test
  void automaticOversizedSyslogKeepsTheNextRecord() {
    LowMemoryDecodeTest.assertOversizedSyslog(ORIGINAL_BYTES);
  }

  @Test
  void automaticCefValidationBeyondBudgetDoesNotRetainTheBody() {
    LowMemoryDecodeTest.assertCefBody(ORIGINAL_BYTES);
  }

  @Test
  void automaticStructuredCefHeaderFarLargerThanTheHeap() {
    LowMemoryDecodeTest.assertStructuredCef(ORIGINAL_BYTES);
  }
}
