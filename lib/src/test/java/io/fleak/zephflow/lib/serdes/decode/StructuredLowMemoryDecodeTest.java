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

import static io.fleak.zephflow.lib.serdes.decode.DecodeTestSupport.decoder;
import static io.fleak.zephflow.lib.serdes.decode.LowMemoryDecodeTest.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.InputStream;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("lowMemory")
class StructuredLowMemoryDecodeTest {
  private static final String XML_EVENTS =
      "{\"format\":{\"type\":\"xml\",\"mode\":\"elements\",\"recordPath\":\"/Events/Event\"}}";
  private static final String YAML_MULTI =
      "{\"format\":{\"type\":\"yaml\",\"mode\":\"multi_document\"}}";

  @BeforeAll
  static void checkHeap() {
    heapIsSmallerThanTheInputs();
  }

  @Test
  void csvFarLargerThanTheHeap() {
    long records = TARGET_BYTES / 220;
    InputStream input = generated(records, i -> i + ",\"" + PAD + "\"\n", "id,pad\n", "");
    assertEquals(
        Map.of("Decoded", records),
        count(decoder("{\"format\":{\"type\":\"csv\"}}"), input, LIMITS));
  }

  @Test
  void hugeCsvFieldIsOversizedAndTheNextRowStillDecodes() {
    InputStream input =
        generated(TARGET_BYTES / 1000, i -> "x".repeat(1000), "id,pad\n1,\"", "\"\n2,ok\n");
    assertEquals(
        Map.of("Oversized", 1L, "Decoded", 1L),
        count(decoder("{\"format\":{\"type\":\"csv\"}}"), input, LIMITS));
  }

  @Test
  void xmlElementsFarLargerThanTheHeap() {
    long records = TARGET_BYTES / 230;
    InputStream input =
        generated(
            records,
            i -> "<Event id=\"" + i + "\"><p>" + PAD + "</p></Event>",
            "<Events>",
            "</Events>");
    assertEquals(Map.of("Decoded", records), count(decoder(XML_EVENTS), input, LIMITS));
  }

  @Test
  void hugeXmlElementIsOversized() {
    InputStream input =
        generated(
            TARGET_BYTES / 1000,
            i -> "x".repeat(1000),
            "<Events><Event>1</Event><Event>",
            "</Event></Events>");
    assertEquals(Map.of("Decoded", 1L, "Oversized", 1L), count(decoder(XML_EVENTS), input, LIMITS));
  }

  @Test
  void yamlDocumentsFarLargerThanTheHeap() {
    long records = TARGET_BYTES / 220;
    InputStream input = generated(records, i -> "---\ni: " + i + "\np: " + PAD + "\n", "", "");
    assertEquals(Map.of("Decoded", records), count(decoder(YAML_MULTI), input, LIMITS));
  }

  @Test
  void hugeYamlDocumentIsOversized() {
    InputStream input =
        generated(TARGET_BYTES / 1000, i -> "x".repeat(1000), "a: 1\n---\nb: ", "\n");
    assertEquals(Map.of("Decoded", 1L, "Oversized", 1L), count(decoder(YAML_MULTI), input, LIMITS));
  }
}
