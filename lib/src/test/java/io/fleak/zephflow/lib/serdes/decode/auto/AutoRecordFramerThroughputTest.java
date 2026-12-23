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
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fleak.zephflow.lib.serdes.decode.DecodeLimits;
import io.fleak.zephflow.lib.serdes.decode.internal.DecodeFlags;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.function.IntFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Frames per second of the automatic framer, the best of a few passes after warm-up. Prints the
 * rates. JSON Lines must stay within a factor of CSV-like lines measured in the same run, a bound
 * far looser than the framer reaches, so that a return of per-byte reads under the JSON probe fails
 * while a slow machine does not.
 */
class AutoRecordFramerThroughputTest {
  private static final int WARM_UP_PASSES = 2;
  private static final int MEASURED_PASSES = 3;
  private static final double MAXIMUM_CSV_LIKE_TO_JSON_LINES_RATIO = 20;

  @Test
  void jsonProbeKeepsUpWithCsvLikeLines() throws IOException {
    assertFrameRates(10_000);
  }

  @Test
  @Tag("extendedRegression")
  void framesJsonLinesWithinAFactorOfCsvLikeLines() throws IOException {
    assertFrameRates(100_000);
  }

  private static void assertFrameRates(int lines) throws IOException {
    double jsonLines =
        measure(
            lines,
            "JSON Lines",
            index ->
                "{\"id\":"
                    + index
                    + ",\"user\":\"user-"
                    + index
                    + "\",\"action\":\"login\",\"ok\":true,\"ms\":"
                    + index % 1000
                    + "}");
    measure(
        lines,
        "mixed",
        index ->
            switch (index % 5) {
              case 0 -> "{\"id\":" + index + ",\"nested\":{\"values\":[1,2,3]}}";
              case 1 -> "<34>Oct 11 22:14:15 host app[" + index + "]: started";
              case 2 -> index + ",user-" + index + ",login,true";
              case 3 -> "user=user-" + index + " action=login ok=true";
              default -> "plain words for line " + index;
            });
    double csvLike =
        measure(
            lines, "CSV-like", index -> index + ",user-" + index + ",login,true," + index % 1000);
    assertTrue(
        jsonLines * MAXIMUM_CSV_LIKE_TO_JSON_LINES_RATIO >= csvLike,
        "JSON Lines framed at "
            + Math.round(jsonLines)
            + " frames/s, CSV-like lines at "
            + Math.round(csvLike));
  }

  private static double measure(int lines, String name, IntFunction<String> line)
      throws IOException {
    byte[] content =
        IntStream.range(0, lines)
            .mapToObj(line)
            .collect(Collectors.joining("\n", "", "\n"))
            .getBytes(StandardCharsets.UTF_8);
    for (int pass = 0; pass < WARM_UP_PASSES; pass++) frameAll(content);
    double rate = 0;
    for (int pass = 0; pass < MEASURED_PASSES; pass++) {
      long start = System.nanoTime();
      int frames = frameAll(content);
      double seconds = (System.nanoTime() - start) / 1e9;
      assertEquals(lines, frames);
      rate = Math.max(rate, frames / seconds);
    }
    System.out.printf("auto framer %s: %d frames/s%n", name, Math.round(rate));
    return rate;
  }

  private static int frameAll(byte[] content) throws IOException {
    var framer =
        new AutoRecordFramer(
            new ByteArrayInputStream(content), DecodeLimits.UNLIMITED, new DecodeFlags(), false);
    int frames = 0;
    while (framer.next() != null) frames++;
    return frames;
  }
}
