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

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

final class LogRecognition {
  private static final String WHITESPACE = "[ \\t\\u00a0]+";
  private static final String ATOM = "[^ \\t\\r\\n\\u00a0]+";
  private static final String HOST_NAME = "[A-Za-z0-9_.:%-]+";
  private static final String MONTH_NAME =
      "(?i:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|Jul(?:y)?|Aug(?:ust)?|Sep(?:tember)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)";
  private static final String CLOCK = "[0-9]{2}:[0-9]{2}:[0-9]{2}(?:[.,][0-9]{1,9})?";
  private static final String FACILITY =
      "(?:kern|user|mail|daemon|auth|syslog|lpr|news|uucp|cron|authpriv|ftp|ntp|audit|alert|clock|local[0-7])";
  private static final String SEVERITY = "(?:emerg|alert|crit|err|warning|notice|info|debug)";
  private static final Pattern PRIORITY = Pattern.compile("<(0|[1-9][0-9]{0,2})>");
  private static final Pattern VERSION = Pattern.compile("[1-9][0-9]{0,2}" + WHITESPACE);
  private static final Pattern DATE_PREFIX = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");
  private static final Pattern SEQUENCE = Pattern.compile("[0-9]+:" + WHITESPACE);
  private static final Pattern DATE_START =
      Pattern.compile(
          "(?:[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt ]|[*.]?"
              + MONTH_NAME
              + WHITESPACE
              + "[0-9]{1,2}"
              + WHITESPACE
              + ")");
  private static final Pattern ISO_TIMESTAMP =
      Pattern.compile(
          "([0-9]{4}-[0-9]{2}-[0-9]{2})[Tt ]("
              + CLOCK
              + ")([Zz]|[+-][0-9]{2}:?[0-9]{2})?(?="
              + WHITESPACE
              + "|:|$)");
  private static final Pattern MONTH_TIMESTAMP =
      Pattern.compile(
          "[*.]?("
              + MONTH_NAME
              + ")"
              + WHITESPACE
              + "([0-9]{1,2})"
              + WHITESPACE
              + "(?:([0-9]{4})"
              + WHITESPACE
              + ")?("
              + CLOCK
              + ")"
              + "(?:"
              + WHITESPACE
              + "([0-9]{4}))?"
              + "(?:"
              + WHITESPACE
              + "(UTC|GMT|[+-][0-9]{2}:[0-9]{2}))?"
              + "(?="
              + WHITESPACE
              + "|:|$)");
  private static final Pattern NAMED_PRIORITY =
      Pattern.compile("<" + FACILITY + "\\." + SEVERITY + ">" + WHITESPACE);
  private static final Pattern NAMED_PREFIX =
      Pattern.compile("(?i)" + FACILITY + "\\." + SEVERITY + ":" + WHITESPACE);
  private static final Pattern HOST = Pattern.compile(HOST_NAME + WHITESPACE);
  private static final Pattern TAG =
      Pattern.compile(
          "[%A-Za-z0-9_./()@-]+(?:\\[[^\\]\\r\\n]*\\](?::[ \\t\\u00a0]*|"
              + WHITESPACE
              + ")|:[ \\t\\u00a0]*)(?=\\S|$)");
  private static final Pattern STRUCTURED_FIELDS =
      Pattern.compile(
          HOST_NAME
              + WHITESPACE
              + ATOM
              + WHITESPACE
              + ATOM
              + WHITESPACE
              + ATOM
              + WHITESPACE
              + "(?=\\[|-(?:"
              + WHITESPACE
              + "|$))");
  private static final Pattern EPOCH_HEADER =
      Pattern.compile(
          "([0-9]+)(?:\\.[0-9]{1,9})?"
              + WHITESPACE
              + HOST_NAME
              + WHITESPACE
              + "[A-Za-z_][A-Za-z0-9_.-]*"
              + WHITESPACE);
  private static final List<String> MONTHS =
      List.of("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec");
  private static final Set<String> SEVERITIES =
      Set.of("unknown", "low", "medium", "high", "very-high");
  private static final int UNKNOWN_BODY = -1;

  private LogRecognition() {}

  /** A recognized envelope may lack a reliable CEF boundary; null means no envelope. */
  record SyslogHeader(int bodyStart) {}

  record Timestamp(int end, boolean namedMonth) {}

  static SyslogHeader syslog(String text) {
    SyslogHeader header = headerAt(text, 0);
    if (header == null) return null;
    while (header.bodyStart() >= 0 && header.bodyStart() < text.length()) {
      SyslogHeader nested = headerAt(text, header.bodyStart());
      if (nested == null) break;
      if (nested.bodyStart() == UNKNOWN_BODY) return nested;
      if (nested.bodyStart() <= header.bodyStart()) break;
      header = nested;
    }
    return header;
  }

  private static SyslogHeader headerAt(String text, int start) {
    int position = start;
    boolean priority = false;
    boolean version = false;
    Matcher match = matchAt(PRIORITY, text, position);
    if (match != null) {
      if (Integer.parseInt(match.group(1)) > 191) return null;
      priority = true;
      position = whitespaceEnd(text, match.end());
      while (position < text.length() && text.charAt(position) == ':') {
        position = whitespaceEnd(text, position + 1);
      }
    } else if (position < text.length() && text.charAt(position) == '<') {
      return null;
    }
    if (!priority) {
      match = matchAt(NAMED_PREFIX, text, position);
      if (match != null) {
        priority = true;
        position = match.end();
      }
    }
    if (priority) {
      match = matchAt(VERSION, text, position);
      if (match != null
          && (timestamp(text, match.end()) != null
              || matchAt(DATE_PREFIX, text, match.end()) != null
              || matchAt(DATE_START, text, match.end()) != null
              || missingTimestamp(text, match.end()))) {
        version = true;
        position = match.end();
      }
    }
    int payloadStart = position;
    while ((match = matchAt(SEQUENCE, text, position)) != null) position = match.end();
    Timestamp timestamp = timestamp(text, position);
    int end;
    if (timestamp != null) {
      end = timestamp.end();
    } else if (version && missingTimestamp(text, position)) {
      end = position + 1;
    } else {
      match = matchAt(EPOCH_HEADER, text, payloadStart);
      if (match != null && match.end() < text.length()) {
        try {
          Instant.ofEpochSecond(Long.parseLong(match.group(1)));
          return new SyslogHeader(match.end());
        } catch (DateTimeException | NumberFormatException ignored) {
          return null;
        }
      }
      if (version || matchAt(DATE_START, text, position) != null) return null;
      return priority && payloadStart < text.length() ? new SyslogHeader(payloadStart) : null;
    }
    if (end < text.length() && text.charAt(end) == ':') end++;
    position = whitespaceEnd(text, end);
    if (position == end || position >= text.length()) return null;
    if (timestamp != null && text.charAt(position) == ':') {
      position = whitespaceEnd(text, position + 1);
      if (position >= text.length()) return null;
    }

    // This field belongs between the timestamp and host, not to the message.
    match = matchAt(NAMED_PRIORITY, text, position);
    if (match != null) position = match.end();
    if (position >= text.length()) return null;

    // An explicit application tag takes precedence over positional header fields.
    Matcher host = matchAt(HOST, text, position);
    if (timestamp != null && host != null && !text.startsWith("CEF:", host.end())) {
      Matcher tag = matchAt(TAG, text, host.end());
      if (tag != null) return new SyslogHeader(tagEnd(text, tag));
    }
    match = matchAt(STRUCTURED_FIELDS, text, position);
    if (match != null) {
      return structuredBody(text, match.end());
    }
    if (timestamp == null) return null;
    match = matchAt(TAG, text, position);
    if (match != null && !text.startsWith("CEF:", position)) {
      return new SyslogHeader(tagEnd(text, match));
    }
    host = matchAt(HOST, text, position);
    if (host == null) return timestamp.namedMonth() ? new SyslogHeader(position) : null;
    position = host.end();
    if (position < text.length() && text.charAt(position) == ':') {
      position = whitespaceEnd(text, position + 1);
    }
    if (text.startsWith("CEF:", position)) {
      return priority || timestamp.namedMonth() || cef(text.substring(position))
          ? new SyslogHeader(position)
          : null;
    }
    match = matchAt(TAG, text, position);
    if (match != null) return new SyslogHeader(tagEnd(text, match));
    return priority || timestamp.namedMonth() ? new SyslogHeader(position) : null;
  }

  private static boolean missingTimestamp(String text, int position) {
    return position < text.length()
        && text.charAt(position) == '-'
        && whitespaceEnd(text, position + 1) > position + 1;
  }

  static Timestamp timestamp(String text, int start) {
    Matcher match = matchAt(ISO_TIMESTAMP, text, start);
    if (match != null) {
      try {
        LocalDate.parse(match.group(1));
        return validClock(match.group(2)) && validOffset(match.group(3))
            ? new Timestamp(match.end(), false)
            : null;
      } catch (DateTimeException ignored) {
        return null;
      }
    }
    match = matchAt(MONTH_TIMESTAMP, text, start);
    if (match == null) return null;
    try {
      if (match.group(3) != null && match.group(5) != null) return null;
      String year = match.group(3) != null ? match.group(3) : match.group(5);
      int month = MONTHS.indexOf(match.group(1).substring(0, 3).toLowerCase(Locale.ROOT)) + 1;
      LocalDate.of(
          year == null ? 2000 : Integer.parseInt(year), month, Integer.parseInt(match.group(2)));
      return validClock(match.group(4)) && validOffset(match.group(6))
          ? new Timestamp(match.end(), true)
          : null;
    } catch (DateTimeException ignored) {
      return null;
    }
  }

  private static boolean validClock(String clock) {
    try {
      LocalTime.parse(clock.replace(',', '.'));
      return true;
    } catch (DateTimeException ignored) {
      return false;
    }
  }

  private static boolean validOffset(String offset) {
    if (offset == null
        || offset.equalsIgnoreCase("z")
        || offset.equals("UTC")
        || offset.equals("GMT")) {
      return true;
    }
    String digits = offset.substring(1).replace(":", "");
    return Integer.parseInt(digits.substring(0, 2)) <= 23
        && Integer.parseInt(digits.substring(2)) <= 59;
  }

  private static Matcher matchAt(Pattern pattern, String text, int start) {
    Matcher matcher = pattern.matcher(text);
    matcher.region(start, text.length());
    return matcher.lookingAt() ? matcher : null;
  }

  private static int whitespaceEnd(String text, int position) {
    while (position < text.length()) {
      char character = text.charAt(position);
      if (character != ' ' && character != '\t' && character != '\u00a0') break;
      position++;
    }
    return position;
  }

  private static int tagEnd(String text, Matcher tag) {
    int end = tag.end();
    return end < text.length() && text.charAt(end) == ':' ? whitespaceEnd(text, end + 1) : end;
  }

  static SyslogHeader structuredBody(String text, int position) {
    if (text.charAt(position) == '-') return new SyslogHeader(whitespaceEnd(text, position + 1));
    Set<String> identifiers = new HashSet<>();
    boolean ambiguous = false;
    while (position < text.length() && text.charAt(position) == '[') {
      int contentStart = position + 1;
      int closing = closingBracket(text, contentStart);
      if (closing < 0) return null;
      String identifier = canonicalIdentifier(text, contentStart, closing);
      if (identifier == null) {
        ambiguous = true;
      } else if (!identifiers.add(identifier)) {
        return null;
      }
      position = closing + 1;
    }
    int bodyStart = whitespaceEnd(text, position);
    if (ambiguous || (position < text.length() && bodyStart == position)) {
      return new SyslogHeader(UNKNOWN_BODY);
    }
    return new SyslogHeader(bodyStart);
  }

  private static int closingBracket(String text, int position) {
    boolean quoted = false;
    for (; position < text.length(); position++) {
      char character = text.charAt(position);
      if (quoted && character == '\\' && position + 1 < text.length()) {
        position++;
      } else if (character == '"') {
        quoted = !quoted;
      } else if (character == ']' && !quoted) {
        return position;
      }
    }
    return -1;
  }

  private static String canonicalIdentifier(String text, int position, int end) {
    int identifierStart = position;
    while (position < end && nameCharacter(text.charAt(position))) position++;
    if (position == identifierStart || position - identifierStart > 32) return null;
    String identifier = text.substring(identifierStart, position);
    while (position < end) {
      if (text.charAt(position++) != ' ') return null;
      int nameStart = position;
      while (position < end && nameCharacter(text.charAt(position))) position++;
      if (position == nameStart
          || position - nameStart > 32
          || position + 1 >= end
          || text.charAt(position) != '='
          || text.charAt(position + 1) != '"') return null;
      position += 2;
      boolean ended = false;
      while (position < end) {
        char character = text.charAt(position++);
        if (character == '"') {
          ended = true;
          break;
        }
        if (character == ']') return null;
        if (character == '\\' && position < end && "\\\"]".indexOf(text.charAt(position)) >= 0)
          position++;
      }
      if (!ended) return null;
    }
    return identifier;
  }

  private static boolean nameCharacter(char character) {
    return character >= '!'
        && character <= '~'
        && character != '='
        && character != '"'
        && character != ']';
  }

  static boolean cef(String text) {
    if (!text.startsWith("CEF:")) return false;
    List<String> fields = new ArrayList<>();
    StringBuilder field = new StringBuilder();
    int position = 4;
    while (position < text.length() && fields.size() < 7) {
      char character = text.charAt(position++);
      if (character == '\\') {
        if (position == text.length()) return false;
        char escaped = text.charAt(position++);
        if (escaped != '\\' && escaped != '|') return false;
        field.append(escaped);
      } else if (character == '|') {
        fields.add(field.toString());
        field.setLength(0);
      } else {
        if (character == '\n' || character == '\r') return false;
        field.append(character);
      }
    }
    if (fields.size() != 7
        || !fields.getFirst().matches("[0-9]+")
        || fields.subList(1, 6).stream().anyMatch(String::isEmpty)) return false;
    String severity = fields.get(6);
    if (!severity.matches("(?:[0-9]|10)")
        && !SEVERITIES.contains(severity.toLowerCase(java.util.Locale.ROOT))) return false;
    String extension = text.substring(position);
    if (extension.isBlank()) return true;
    return extension(extension);
  }

  private static boolean extension(String text) {
    int position = 0;
    while (position < text.length() && text.charAt(position) == ' ') position++;
    int keyStart = position;
    while (position < text.length() && extensionKey(text.charAt(position))) position++;
    if (position == keyStart || position == text.length() || text.charAt(position++) != '=')
      return false;
    int valueStart = position;
    while (position < text.length()) {
      char character = text.charAt(position++);
      if (character == '\n' || character == '\r') return false;
      if (character == '\\') {
        if (position == text.length() || "\\=nr".indexOf(text.charAt(position++)) < 0) return false;
      } else if (character == '=') {
        int start = position - 2;
        while (start >= valueStart && extensionKey(text.charAt(start))) start--;
        if (start < valueStart || text.charAt(start) != ' ' || start == position - 2) return false;
        valueStart = position;
      }
    }
    return true;
  }

  private static boolean extensionKey(char character) {
    return character >= 'A' && character <= 'Z'
        || character >= 'a' && character <= 'z'
        || character >= '0' && character <= '9'
        || character == '_'
        || character == '.';
  }
}
