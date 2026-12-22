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

import static io.fleak.zephflow.lib.serdes.decode.CodecDecodeTest.LZ4;
import static io.fleak.zephflow.lib.serdes.decode.CodecDecodeTest.completeLines;
import static io.fleak.zephflow.lib.serdes.decode.CodecDecodeTest.numbered;
import static io.fleak.zephflow.lib.serdes.decode.DecodeTestSupport.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import org.apache.commons.compress.compressors.lz4.FramedLZ4CompressorOutputStream;
import org.apache.commons.compress.compressors.lz4.FramedLZ4CompressorOutputStream.BlockSize;
import org.apache.commons.compress.compressors.lz4.FramedLZ4CompressorOutputStream.Parameters;
import org.junit.jupiter.api.Test;

class Lz4WindowCodecDecodeTest {
  @Test
  void lz4LinkedBlocksWithoutBlockChecksumsStreamThroughTheWindow() throws IOException {
    String text = numbered(50_000);
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (OutputStream out =
        new FramedLZ4CompressorOutputStream(
            bytes, new Parameters(BlockSize.K64, true, false, true))) {
      out.write(utf8(text));
    }
    assertEquals(completeLines(text), decode(LZ4.config(), bytes.toByteArray()));
  }
}
