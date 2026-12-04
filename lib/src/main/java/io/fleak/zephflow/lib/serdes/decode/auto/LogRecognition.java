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

  enum PrefixStatus {
    MATCH,
    NO_MATCH,
    NEED_MORE
  }

  record PrefixResult(PrefixStatus status, CefPrefix continuation) {}

  interface Identities {
    boolean add(String identifier);

    default boolean complete() {
      return true;
    }
  }

  private static final class PrefixAttempt {
    final Identities identities;
    boolean incomplete;
    CefPrefix continuation;

    PrefixAttempt(Identities identities) {
      this.identities = identities;
    }
  }

  static PrefixResult prefix(String text, boolean complete) {
    return prefix(text, complete, new HashSet<String>()::add);
  }

  static PrefixResult prefix(String text, boolean complete, Identities identities) {
    if (complete) {
      return new PrefixResult(
          headerAt(text, 0) == null ? PrefixStatus.NO_MATCH : PrefixStatus.MATCH, null);
    }
    PrefixAttempt attempt = new PrefixAttempt(identities);
    SyslogHeader header = headerAt(text, 0, attempt);
    if (attempt.continuation != null) {
      return new PrefixResult(attempt.continuation.status(false), attempt.continuation);
    }
    return new PrefixResult(
        attempt.incomplete
            ? PrefixStatus.NEED_MORE
            : header == null ? PrefixStatus.NO_MATCH : PrefixStatus.MATCH,
        null);
  }

  private static SyslogHeader headerAt(String text, int start) {
    return headerAt(text, start, null);
  }

  private static SyslogHeader headerAt(String text, int start, PrefixAttempt attempt) {
    int position = start;
    boolean priority = false;
    boolean version = false;
    Matcher match = matchAt(PRIORITY, text, position, attempt);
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
      match = matchAt(NAMED_PREFIX, text, position, attempt);
      if (match != null) {
        priority = true;
        position = match.end();
      }
    }
    if (priority) {
      match = matchAt(VERSION, text, position, attempt);
      if (match != null
          && (timestamp(text, match.end(), attempt) != null
              || matchAt(DATE_PREFIX, text, match.end(), attempt) != null
              || matchAt(DATE_START, text, match.end(), attempt) != null
              || missingTimestamp(text, match.end()))) {
        version = true;
        position = match.end();
      }
    }
    int payloadStart = position;
    while ((match = matchAt(SEQUENCE, text, position, attempt)) != null) position = match.end();
    Timestamp timestamp = timestamp(text, position, attempt);
    int end;
    if (timestamp != null) {
      end = timestamp.end();
    } else if (version && missingTimestamp(text, position)) {
      end = position + 1;
    } else {
      match = matchAt(EPOCH_HEADER, text, payloadStart, attempt);
      if (match != null && match.end() < text.length()) {
        try {
          Instant.ofEpochSecond(Long.parseLong(match.group(1)));
          return new SyslogHeader(match.end());
        } catch (DateTimeException | NumberFormatException ignored) {
          return null;
        }
      }
      if (version || matchAt(DATE_START, text, position, attempt) != null) return null;
      return priority && payloadStart < text.length() ? new SyslogHeader(payloadStart) : null;
    }
    if (end < text.length() && text.charAt(end) == ':') end++;
    position = whitespaceEnd(text, end);
    if (position == end || position >= text.length()) {
      if (attempt != null && position >= text.length()) attempt.incomplete = true;
      return null;
    }
    if (timestamp != null && text.charAt(position) == ':') {
      position = whitespaceEnd(text, position + 1);
      if (position >= text.length()) {
        if (attempt != null) attempt.incomplete = true;
        return null;
      }
    }

    // This field belongs between the timestamp and host, not to the message.
    match = matchAt(NAMED_PRIORITY, text, position, attempt);
    if (match != null) position = match.end();
    if (position >= text.length()) {
      if (attempt != null) attempt.incomplete = true;
      return null;
    }

    // An explicit application tag takes precedence over positional header fields.
    Matcher host = matchAt(HOST, text, position, attempt);
    if (timestamp != null && host != null && !text.startsWith("CEF:", host.end())) {
      Matcher tag = matchAt(TAG, text, host.end(), attempt);
      if (tag != null) return new SyslogHeader(tagEnd(text, tag));
    }
    if (attempt != null && !attempt.incomplete && timestamp != null && host != null) {
      int body = host.end();
      if (body < text.length() && text.charAt(body) == ':') body = whitespaceEnd(text, body + 1);
      if (text.startsWith("CEF:", body)) {
        boolean fallback =
            priority
                || timestamp.namedMonth()
                || (!text.startsWith("CEF:", position) && matchAt(TAG, text, position) != null);
        attempt.continuation = new CefPrefix(text, host.end(), body, fallback, attempt.identities);
      }
    }
    match = matchAt(STRUCTURED_FIELDS, text, position, attempt);
    if (match != null) {
      return structuredBody(text, match.end(), attempt);
    }
    if (timestamp == null) return null;
    match = matchAt(TAG, text, position, attempt);
    if (match != null && !text.startsWith("CEF:", position)) {
      return new SyslogHeader(tagEnd(text, match));
    }
    host = matchAt(HOST, text, position, attempt);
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
    match = matchAt(TAG, text, position, attempt);
    if (match != null) return new SyslogHeader(tagEnd(text, match));
    return priority || timestamp.namedMonth() ? new SyslogHeader(position) : null;
  }

  private static boolean missingTimestamp(String text, int position) {
    return position < text.length()
        && text.charAt(position) == '-'
        && whitespaceEnd(text, position + 1) > position + 1;
  }

  static Timestamp timestamp(String text, int start) {
    return timestamp(text, start, null);
  }

  private static Timestamp timestamp(String text, int start, PrefixAttempt attempt) {
    Matcher match = matchAt(ISO_TIMESTAMP, text, start, attempt);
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
    match = matchAt(MONTH_TIMESTAMP, text, start, attempt);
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

  private static Matcher matchAt(Pattern pattern, String text, int start, PrefixAttempt attempt) {
    Matcher matcher = pattern.matcher(text);
    matcher.region(start, text.length());
    boolean matched = matcher.lookingAt();
    if (attempt != null && (matcher.hitEnd() || (matched && matcher.requireEnd()))) {
      attempt.incomplete = true;
    }
    return matched ? matcher : null;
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
    return structuredBody(text, position, null);
  }

  private static SyslogHeader structuredBody(String text, int position, PrefixAttempt attempt) {
    if (text.charAt(position) == '-') return new SyslogHeader(whitespaceEnd(text, position + 1));
    Set<String> identifiers = new HashSet<>();
    boolean ambiguous = false;
    while (position < text.length() && text.charAt(position) == '[') {
      int contentStart = position + 1;
      int closing = closingBracket(text, contentStart);
      if (closing < 0) {
        if (attempt != null) attempt.incomplete = true;
        return null;
      }
      String identifier = canonicalIdentifier(text, contentStart, closing);
      if (identifier == null) {
        ambiguous = true;
      } else if (!identifiers.add(identifier)) {
        return null;
      }
      position = closing + 1;
    }
    if (attempt != null && position == text.length()) attempt.incomplete = true;
    int bodyStart = whitespaceEnd(text, position);
    if (ambiguous || (position < text.length() && bodyStart == position)) {
      return new SyslogHeader(UNKNOWN_BODY);
    }
    return new SyslogHeader(bodyStart);
  }

  private static int closingBracket(String text, int position) {
    BracketState bracket = new BracketState();
    for (; position < text.length(); position++) {
      if (bracket.closes(text.charAt(position))) return position;
    }
    return -1;
  }

  private static String canonicalIdentifier(String text, int position, int end) {
    BlockIdentity identity = new BlockIdentity();
    for (; position < end; position++) identity.accept(text.charAt(position));
    return identity.complete();
  }

  private static final class BracketState {
    private boolean quoted;
    private boolean escaped;

    boolean closes(char character) {
      if (escaped) escaped = false;
      else if (quoted && character == '\\') escaped = true;
      else if (character == '"') quoted = !quoted;
      else if (character == ']' && !quoted) return true;
      return false;
    }
  }

  private static final class BlockIdentity {
    private enum Part {
      IDENTIFIER,
      NAME,
      QUOTE,
      VALUE,
      ESCAPE,
      SPACE
    }

    private Part part = Part.IDENTIFIER;
    private final StringBuilder identifier = new StringBuilder();
    private int nameLength;
    private boolean valid = true;

    void accept(char character) {
      if (!valid) return;
      switch (part) {
        case IDENTIFIER -> {
          if (nameCharacter(character)) {
            if (identifier.length() == 32) valid = false;
            else identifier.append(character);
          } else if (character == ' ' && !identifier.isEmpty()) part = Part.NAME;
          else valid = false;
        }
        case NAME -> {
          if (nameCharacter(character)) {
            if (++nameLength > 32) valid = false;
          } else if (character == '=' && nameLength > 0) part = Part.QUOTE;
          else valid = false;
        }
        case QUOTE -> {
          if (character == '"') part = Part.VALUE;
          else valid = false;
        }
        case VALUE -> value(character);
        case ESCAPE -> {
          part = Part.VALUE;
          if ("\\\"]".indexOf(character) < 0) value(character);
        }
        case SPACE -> {
          if (character == ' ') {
            part = Part.NAME;
            nameLength = 0;
          } else valid = false;
        }
      }
    }

    private void value(char character) {
      if (character == '"') part = Part.SPACE;
      else if (character == ']') valid = false;
      else if (character == '\\') part = Part.ESCAPE;
    }

    String complete() {
      return valid && !identifier.isEmpty() && (part == Part.IDENTIFIER || part == Part.SPACE)
          ? identifier.toString()
          : null;
    }
  }

  /** Tracks positional fields competing with CEF without retaining their values. */
  static final class CefPrefix {
    private final CefValidation cef = new CefValidation();
    private final boolean fallback;
    private final int cefOffset;
    private long position;
    private int atoms;
    private boolean atom;
    private boolean positionalRejected;
    private boolean dash;
    private boolean positionalMatched;
    private StructuredPrefix structured;
    private final Identities identities;

    CefPrefix(
        String text, int fieldsStart, int bodyStart, boolean fallback, Identities identities) {
      this.identities = identities;
      this.fallback = fallback;
      cefOffset = bodyStart - fieldsStart;
      for (int index = fieldsStart; index < text.length(); index++) accept(text.charAt(index));
    }

    void accept(char character) {
      if (position++ >= cefOffset) cef.accept(character);
      if (positionalRejected || positionalMatched) return;
      if (structured != null) {
        structured.accept(character);
      } else if (dash) {
        if (whitespace(character)) positionalMatched = true;
        else positionalRejected = true;
      } else if (atoms < 3) {
        if (whitespace(character)) {
          if (atom) atoms++;
          atom = false;
        } else atom = true;
      } else if (!whitespace(character)) {
        if (character == '[') structured = new StructuredPrefix(identities);
        else if (character == '-') dash = true;
        else positionalRejected = true;
      }
    }

    PrefixStatus status(boolean complete) {
      if (structured != null) return structured.status(complete);
      if (positionalMatched || (dash && !positionalRejected && complete)) return PrefixStatus.MATCH;
      if (complete) return fallback || cef.complete() ? PrefixStatus.MATCH : PrefixStatus.NO_MATCH;
      if (!positionalRejected) return PrefixStatus.NEED_MORE;
      if (fallback) return PrefixStatus.MATCH;
      return cef.possible() ? PrefixStatus.NEED_MORE : PrefixStatus.NO_MATCH;
    }
  }

  private static final class StructuredPrefix {
    private final Identities identifiers;
    private BracketState bracket = new BracketState();
    private BlockIdentity identity = new BlockIdentity();
    private boolean between;
    private PrefixStatus result = PrefixStatus.NEED_MORE;

    StructuredPrefix(Identities identifiers) {
      this.identifiers = identifiers;
    }

    void accept(char character) {
      if (result != PrefixStatus.NEED_MORE) return;
      if (between) {
        if (character != '[') {
          result = identifiers.complete() ? PrefixStatus.MATCH : PrefixStatus.NO_MATCH;
          return;
        }
        bracket = new BracketState();
        identity = new BlockIdentity();
        between = false;
      } else if (bracket.closes(character)) {
        String identifier = identity.complete();
        if (identifier != null && !identifiers.add(identifier)) result = PrefixStatus.NO_MATCH;
        between = true;
      } else identity.accept(character);
    }

    PrefixStatus status(boolean complete) {
      if (result != PrefixStatus.NEED_MORE) return result;
      return complete
          ? (between && identifiers.complete() ? PrefixStatus.MATCH : PrefixStatus.NO_MATCH)
          : result;
    }
  }

  private static boolean whitespace(char character) {
    return character == ' ' || character == '\t' || character == '\u00a0';
  }

  private static boolean nameCharacter(char character) {
    return character >= '!'
        && character <= '~'
        && character != '='
        && character != '"'
        && character != ']';
  }

  static boolean cef(String text) {
    CefValidation validation = new CefValidation();
    for (int position = 0; position < text.length(); position++) {
      validation.accept(text.charAt(position));
    }
    return validation.complete();
  }

  /** The same grammar serves complete records and a CEF body read beyond the retained prefix. */
  static final class CefValidation {
    private int prefixLength;
    private int field;
    private boolean content;
    private boolean valid = true;
    private boolean escaped;
    private final StringBuilder severity = new StringBuilder();
    private boolean extensionBlank = true;
    private boolean extensionValid = true;
    private boolean key;
    private boolean value;
    private boolean rawKey;
    private boolean rawKeyAfterSpace;
    private boolean rawSpace;

    void accept(char character) {
      if (!valid) return;
      if (prefixLength < 4) {
        valid = character == "CEF:".charAt(prefixLength++);
      } else if (field < 7) {
        header(character);
      } else {
        extension(character);
      }
    }

    private void header(char character) {
      if (escaped) {
        escaped = false;
        if (character != '\\' && character != '|') {
          valid = false;
          return;
        }
        fieldCharacter(character);
      } else if (character == '\\') {
        escaped = true;
      } else if (character == '|') {
        if (!content
            || (field == 6
                && !severity.toString().matches("(?:[0-9]|10)")
                && !SEVERITIES.contains(severity.toString().toLowerCase(Locale.ROOT)))) {
          valid = false;
        }
        field++;
        content = false;
      } else if (character == '\n' || character == '\r') {
        valid = false;
      } else {
        fieldCharacter(character);
      }
    }

    private void fieldCharacter(char character) {
      content = true;
      if (field == 0 && (character < '0' || character > '9')) valid = false;
      if (field == 6) {
        if (severity.length() == 9) valid = false;
        else severity.append(character);
      }
    }

    private void extension(char character) {
      extensionBlank &= Character.isWhitespace(character);
      if (!extensionValid) return;
      if (!value) {
        if (!key && character == ' ') return;
        if (extensionKey(character)) key = true;
        else if (key && character == '=') value = true;
        else extensionValid = false;
        return;
      }
      if (character == '\n' || character == '\r') extensionValid = false;
      else if (escaped) {
        escaped = false;
        if ("\\=nr".indexOf(character) < 0) extensionValid = false;
      } else if (character == '\\') {
        escaped = true;
      } else if (character == '=') {
        if (!rawKey || !rawKeyAfterSpace) extensionValid = false;
        rawKey = false;
        rawSpace = false;
        return;
      }
      // The original extension grammar examines the raw characters before an unescaped '='.
      if (extensionKey(character)) {
        if (!rawKey) rawKeyAfterSpace = rawSpace;
        rawKey = true;
      } else {
        rawKey = false;
      }
      rawSpace = character == ' ';
    }

    boolean possible() {
      return valid && (field < 7 || extensionBlank || extensionValid);
    }

    boolean complete() {
      return valid
          && prefixLength == 4
          && field == 7
          && (extensionBlank || (extensionValid && value && !escaped));
    }
  }

  private static boolean extensionKey(char character) {
    return character >= 'A' && character <= 'Z'
        || character >= 'a' && character <= 'z'
        || character >= '0' && character <= '9'
        || character == '_'
        || character == '.';
  }
}
