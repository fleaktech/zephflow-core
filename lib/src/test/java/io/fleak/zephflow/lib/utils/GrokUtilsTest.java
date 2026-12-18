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
package io.fleak.zephflow.lib.utils;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.opensearch.grok.Grok;

class GrokUtilsTest {

  private static final Duration TEST_DEADLINE = Duration.ofSeconds(20);

  @Test
  void catastrophicBacktrackingIsInterrupted() {
    var grok =
        GrokUtils.compile(
            "%{GREEDYDATA:a} %{GREEDYDATA:b} %{GREEDYDATA:c} %{GREEDYDATA:d} %{GREEDYDATA:e} END",
            s -> {});
    var input =
        IntStream.range(0, 500).mapToObj(i -> "word" + i % 10).collect(Collectors.joining(" "));

    var thrown =
        assertTimeoutPreemptively(
            TEST_DEADLINE, () -> assertThrows(RuntimeException.class, () -> grok.captures(input)));

    assertEquals("grok pattern matching was interrupted after [1000] ms", thrown.getMessage());
  }

  @Test
  void unixPathNoMatchOnLongPathReturnsQuickly() {
    var grok = GrokUtils.compile("%{UNIXPATH:path} END", s -> {});
    var input = "/" + "a".repeat(4096) + " x";

    assertNull(assertTimeoutPreemptively(TEST_DEADLINE, () -> grok.captures(input)));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "/"})
  void pathNoMatchOnLongLetterRunReturnsQuickly(String prefix) {
    var grok = GrokUtils.compile("%{PATH:path} END", s -> {});
    var input = prefix + "a".repeat(16 * 1024) + " x END";

    assertNull(assertTimeoutPreemptively(TEST_DEADLINE, () -> grok.captures(input)));
  }

  @ParameterizedTest
  @ValueSource(strings = {"/a", "/", "\\"})
  void pathNoMatchOnLongSeparatorRunReturnsQuickly(String unit) {
    var grok = GrokUtils.compile("%{PATH:path} END", s -> {});
    var input = unit.repeat(16 * 1024 / unit.length()) + "? x END";

    assertNull(assertTimeoutPreemptively(TEST_DEADLINE, () -> grok.captures(input)));
  }

  @Test
  void unixPathNoMatchOnManySegmentsReturnsQuickly() {
    var grok = GrokUtils.compile("%{UNIXPATH:path} END", s -> {});
    var input = "/a".repeat(8 * 1024) + " x END";

    assertNull(assertTimeoutPreemptively(TEST_DEADLINE, () -> grok.captures(input)));
  }

  @Test
  void pathOfSixtyFourSegmentsMatchesWhole() {
    var grok = GrokUtils.compile("%{WORD:word} %{PATH:path} END", s -> {});
    var unixPath = "/a".repeat(64);
    var windowsPath = "C:" + "\\a".repeat(64);

    assertEquals(Map.of("word", "x", "path", unixPath), grok.captures("x " + unixPath + " END"));
    assertEquals(
        Map.of("word", "x", "path", windowsPath), grok.captures("x " + windowsPath + " END"));
  }

  @Test
  void pathOfMoreThanSixtyFourSegmentsMatchesOnlySixtyFour() {
    var path = "/a".repeat(65);

    assertEquals(
        Map.of("path", "/a".repeat(64)),
        GrokUtils.compile("%{PATH:path} END", s -> {}).captures(path + " END"));
    assertEquals(
        Map.of("word", "x", "path", "/a".repeat(64)),
        GrokUtils.compile("%{WORD:word} %{PATH:path}", s -> {}).captures("x " + path));
    assertNull(
        GrokUtils.compile("%{WORD:word} %{PATH:path} END", s -> {}).captures("x " + path + " END"));
  }

  @Test
  void windowsPathOfMoreThanSixtyFourSegmentsMatchesOnlyFromItsPrefix() {
    var path = "C:" + "\\a".repeat(65);

    assertEquals(
        Map.of("path", "C:" + "\\a".repeat(64)),
        GrokUtils.compile("%{WINPATH:path}", s -> {}).captures(path));
    assertNull(GrokUtils.compile("%{PATH:path} END", s -> {}).captures(path + " END"));
  }

  @Test
  void unixPathOnLongPathCaptures() {
    var grok = GrokUtils.compile("%{UNIXPATH:path} END", s -> {});
    var path = "/" + "a".repeat(4096);

    assertEquals(Map.of("path", path), grok.captures(path + " END"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "/var/log/app.log END",
        "/a/b\\ c/d END",
        "x /usr/local/bin/ END",
        "/ END",
        "//a//b END",
        "/a\\.b END",
        "/a\\/b END",
        "/a\\",
        "/trailing\\ END",
        "/a/b c END",
        "/a END /b END",
        "/\\\\ END",
        "no path END",
        "/ünï/cödé END"
      })
  void unixPathCapturesMatchBuiltinDefinition(String input) {
    for (var pattern : new String[] {"%{UNIXPATH:path} END", "%{PATH:path} END"}) {
      var builtin = new Grok(Grok.BUILTIN_PATTERNS, pattern, s -> {});
      var actual = GrokUtils.compile(pattern, s -> {});

      assertEquals(builtin.captures(input), actual.captures(input), pattern);
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "C:\\Windows\\System32",
        "xC:\\a",
        "abc:\\d\\e",
        "foo \\\\srv\\share",
        "C:/a",
        "a:b:\\c",
        "C:\\a b\\c",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:\\x"
      })
  void windowsPathCapturesMatchBuiltinDefinition(String input) {
    for (var pattern : new String[] {"%{PATH:path}", "%{WINPATH:path}"}) {
      var builtin = new Grok(Grok.BUILTIN_PATTERNS, pattern, s -> {});
      var actual = GrokUtils.compile(pattern, s -> {});

      assertEquals(builtin.captures(input), actual.captures(input), pattern);
    }
    assertNotNull(GrokUtils.compile("%{PATH:path}", s -> {}).captures(input));
  }

  @Test
  void windowsPathPrefixLongerThanBoundCapturesOnlyItsLastLetters() {
    var grok = GrokUtils.compile("%{WINPATH:path}", s -> {});

    assertEquals(Map.of("path", "a".repeat(32) + ":\\x"), grok.captures("a".repeat(33) + ":\\x"));
  }

  @Test
  void expansionThatRunsPastTheLimitIsRejected() {
    var pattern = "%{FOO=" + "a".repeat(200) + "{ %{WORD:x}";

    var thrown =
        assertTimeoutPreemptively(
            TEST_DEADLINE,
            () ->
                assertThrows(
                    IllegalArgumentException.class, () -> GrokUtils.compile(pattern, s -> {})));

    assertEquals(
        "grok expression could not be expanded within [1000] ms: " + pattern, thrown.getMessage());
  }
}
