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

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import io.fleak.zephflow.lib.serdes.decode.DecodeLimits;
import io.fleak.zephflow.lib.serdes.decode.LimitKind;
import io.fleak.zephflow.lib.serdes.decode.internal.BudgetCaptureStream;
import io.fleak.zephflow.lib.serdes.decode.internal.DecodeFlags;
import io.fleak.zephflow.lib.serdes.decode.json.JsonRecognition;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Objects;

final class AutoRecordFramer {
  record Frame(byte[] bytes, long offset, long length, long limit, LimitKind kind) {
    boolean oversized() {
      return limit > 0 && length > limit;
    }
  }

  private final InputStream input;
  private final byte[] buffer = new byte[8192];
  private final DecodeLimits limits;
  private final DecodeFlags flags;
  private final ArrayDeque<ByteBuffer> replay = new ArrayDeque<>();
  private final boolean yamlDocuments;
  private int next = -2;
  private int bufferPosition;
  private int bufferLength;
  private long position;
  private byte[] pendingYamlLine;
  private long pendingYamlOffset;
  private long pendingYamlLength;

  AutoRecordFramer(
      InputStream input, DecodeLimits limits, DecodeFlags flags, boolean yamlDocuments) {
    this.input = input;
    this.limits = limits;
    this.flags = flags;
    this.yamlDocuments = yamlDocuments;
  }

  Frame next() throws IOException {
    if (yamlDocuments) return yaml();
    if (peek() < 0) return null;
    long start = position;
    Retained bytes =
        new Retained(
            limits.maxRecordBytes() == 0 || limits.maxDocumentBytes() == 0
                ? 0
                : Math.max(limits.maxRecordBytes(), limits.maxDocumentBytes()));
    if (position == 0 && peek() == 0xEF) {
      bytes.add(read());
      if (peek() == 0xBB) {
        bytes.add(read());
        if (peek() == 0xBF) bytes.add(read());
      }
    }
    while (peek() == ' ' || peek() == '\t') bytes.add(read());
    if (peek() == '{' || peek() == '[') {
      unread(bytes.bytes());
      Frame document = json(start);
      if (document != null) return document;
      bytes = new Retained(limits.maxRecordBytes());
    }
    try (SyslogPrefix recognition = new SyslogPrefix(limits, start == 0, flags)) {
      for (byte value : bytes.bytes()) recognition.accept(value & 255);
      boolean firstLine = true;
      boolean syslog = recognition.status() == LogRecognition.PrefixStatus.MATCH;
      boolean quoted = false;
      boolean fieldStart = bytes.length == 0;
      boolean quoteSeen = false;
      bytes.limit(limits.maxRecordBytes());
      while (peek() >= 0) {
        int character = read();
        boolean separator = character == '\n' || character == '\r';
        if (firstLine) {
          if (separator) {
            syslog = recognition.finish() == LogRecognition.PrefixStatus.MATCH;
            firstLine = false;
          } else {
            recognition.accept(character);
            syslog = recognition.status() == LogRecognition.PrefixStatus.MATCH;
          }
        }
        if (syslog) {
          if (separator) {
            if (character == '\r' && peek() == '\n') read();
            break;
          }
          bytes.add(character);
          continue;
        }
        if (quoted) {
          if (quoteSeen) {
            if (character == '"') {
              quoteSeen = false;
              bytes.add(character);
              continue;
            }
            quoted = false;
            quoteSeen = false;
          } else {
            if (character == '"') quoteSeen = true;
            bytes.add(character);
            continue;
          }
        }
        if (character == '\n' || character == '\r') {
          if (character == '\r' && peek() == '\n') read();
          break;
        }
        if (fieldStart && character == '"') quoted = true;
        fieldStart = character == ',';
        bytes.add(character);
      }
      if (firstLine) recognition.finish();
      return bytes.frame(start, limits.maxRecordBytes(), LimitKind.MAX_RECORD_BYTES);
    }
  }

  long consumedEnd() {
    return pendingYamlLine == null ? position : pendingYamlOffset;
  }

  private Frame json(long start) throws IOException {
    ByteArrayOutputStream captured = new ByteArrayOutputStream();
    long documentMaximum = limits.maxDocumentBytes();
    long budget =
        documentMaximum > 0
            ? documentMaximum + BudgetCaptureStream.READ_AHEAD_SLACK
            : Long.MAX_VALUE;
    InputStream probe =
        new InputStream() {
          @Override
          public int read() throws IOException {
            if (captured.size() >= budget) throw budgetExceeded();
            int value = AutoRecordFramer.this.read();
            if (value >= 0) captured.write(value);
            return value;
          }

          /**
           * Fills {@code target} up to {@code count} bytes or the end of input, as single-byte
           * reads would, and marks the budget when it cuts the fill short, as the next single-byte
           * read would have.
           */
          @Override
          public int read(byte[] target, int offset, int count) throws IOException {
            Objects.checkFromIndexSize(offset, count, target.length);
            if (count == 0) return 0;
            if (captured.size() >= budget) throw budgetExceeded();
            int allowed = (int) Math.min(count, budget - captured.size());
            int copied = AutoRecordFramer.this.read(target, offset, allowed);
            if (copied < 0) return -1;
            captured.write(target, offset, copied);
            if (copied == allowed && allowed < count) markBudget();
            return copied;
          }

          private IOException budgetExceeded() {
            markBudget();
            return new IOException("JSON document exceeds maxDocumentBytes");
          }

          private void markBudget() {
            flags.markBudget(
                new DecodeFlags.BudgetExceeded(
                    start,
                    LimitKind.MAX_DOCUMENT_BYTES,
                    documentMaximum,
                    captured.size(),
                    new byte[0]));
          }
        };
    try (JsonParser parser = JsonRecognition.parser(probe)) {
      JsonToken token = parser.nextToken();
      if (token != JsonToken.START_OBJECT && token != JsonToken.START_ARRAY) {
        unread(captured.toByteArray());
        return null;
      }
      parser.skipChildren();
      byte[] bytes = captured.toByteArray();
      int end = Math.toIntExact(parser.currentLocation().getByteOffset());
      unread(Arrays.copyOfRange(bytes, end, bytes.length));
      int following = peek();
      if (following >= 0
          && following != ' '
          && following != '\t'
          && following != '\r'
          && following != '\n'
          && following != '{'
          && following != '[') {
        unread(Arrays.copyOf(bytes, end));
        return null;
      }
      boolean multiline = false;
      for (int index = 0; index < end; index++)
        multiline |= bytes[index] == '\n' || bytes[index] == '\r';
      long maximum = multiline ? limits.maxDocumentBytes() : limits.maxRecordBytes();
      while (peek() == ' ' || peek() == '\t') read();
      if (peek() == '\r') read();
      if (peek() == '\n') read();
      return new Frame(
          maximum > 0 && end > maximum ? new byte[0] : Arrays.copyOf(bytes, end),
          start,
          end,
          maximum,
          multiline ? LimitKind.MAX_DOCUMENT_BYTES : LimitKind.MAX_RECORD_BYTES);
    } catch (JsonProcessingException exception) {
      if (flags.anySet()) throw exception;
      unread(captured.toByteArray());
      return null;
    }
  }

  private void unread(byte[] bytes) {
    if (next >= 0) replay.addFirst(ByteBuffer.wrap(new byte[] {(byte) next}));
    next = -2;
    if (bytes.length > 0) replay.addFirst(ByteBuffer.wrap(bytes));
    position -= bytes.length;
  }

  private Frame yaml() throws IOException {
    if (pendingYamlLine == null && peek() < 0) return null;
    long start = pendingYamlLine == null ? position : pendingYamlOffset;
    Retained document = new Retained(limits.maxDocumentBytes());
    boolean begun = pendingYamlLine != null;
    if (pendingYamlLine != null) {
      document.add(pendingYamlLine);
      document.length += pendingYamlLength - pendingYamlLine.length;
      pendingYamlLine = null;
    }
    while (peek() >= 0) {
      long lineOffset = position;
      Retained line = new Retained(limits.maxDocumentBytes());
      while (peek() >= 0) {
        int character = read();
        line.add(character);
        if (character == '\n') break;
      }
      byte[] value = line.bytes();
      boolean marker =
          value.length >= 3
              && value[0] == '-'
              && value[1] == '-'
              && value[2] == '-'
              && (value.length == 3
                  || value[3] == ' '
                  || value[3] == '\t'
                  || value[3] == '\r'
                  || value[3] == '\n');
      if (marker && begun) {
        pendingYamlLine = value;
        pendingYamlOffset = lineOffset;
        pendingYamlLength = line.length;
        break;
      }
      String lineText = new String(value, StandardCharsets.UTF_8).stripLeading();
      if (lineOffset == 0 && lineText.startsWith("\uFEFF"))
        lineText = lineText.substring(1).stripLeading();
      if (!lineText.isBlank() && !lineText.startsWith("#") && !lineText.startsWith("%"))
        begun = true;
      document.add(value);
      document.length += line.length - value.length;
    }
    return document.frame(start, limits.maxDocumentBytes(), LimitKind.MAX_DOCUMENT_BYTES);
  }

  private int peek() throws IOException {
    checkInterrupted();
    if (next == -2) {
      while (!replay.isEmpty() && !replay.getFirst().hasRemaining()) replay.removeFirst();
      if (!replay.isEmpty()) next = replay.getFirst().get() & 255;
      else next = bufferPosition < bufferLength || fill() ? buffer[bufferPosition++] & 255 : -1;
    }
    return next;
  }

  private void checkInterrupted() throws InterruptedIOException {
    if (!Thread.currentThread().isInterrupted()) return;
    var failure = new InterruptedIOException("Format framing interrupted");
    flags.markRead(failure);
    throw failure;
  }

  /** Reads the input once into the empty buffer; false at its end. */
  private boolean fill() throws IOException {
    bufferPosition = 0;
    bufferLength = 0;
    int length = input.read(buffer, 0, buffer.length);
    if (length <= 0) return false;
    bufferLength = length;
    return true;
  }

  private int read() throws IOException {
    int value = peek();
    next = -2;
    if (value >= 0) position++;
    return value;
  }

  /**
   * Reads up to {@code count} bytes, stopping early at the end of input, as {@link
   * InputStream#read(byte[], int, int)} does over single-byte reads: a failure after the first byte
   * returns the bytes read so far, and the next read meets it again.
   */
  private int read(byte[] target, int offset, int count) throws IOException {
    int first = read();
    if (first < 0) return -1;
    target[offset] = (byte) first;
    int copied = 1;
    try {
      while (copied < count) {
        int length = copy(target, offset + copied, count - copied);
        if (length == 0) break;
        copied += length;
      }
    } catch (IOException ignored) {
      // Returned on the next read, which goes to the input again.
    }
    position += copied - 1;
    return copied;
  }

  /**
   * Copies from the replay, else from the buffer, filling it when empty; 0 at the end of input. A
   * fill yields one byte so that, as with single-byte reads, an interrupt that arrived during it
   * stops the rest.
   */
  private int copy(byte[] target, int offset, int count) throws IOException {
    checkInterrupted();
    while (!replay.isEmpty() && !replay.getFirst().hasRemaining()) replay.removeFirst();
    if (!replay.isEmpty()) {
      ByteBuffer replayed = replay.getFirst();
      int length = Math.min(replayed.remaining(), count);
      replayed.get(target, offset, length);
      return length;
    }
    if (bufferPosition == bufferLength) {
      if (!fill()) return 0;
      target[offset] = buffer[bufferPosition++];
      return 1;
    }
    int length = Math.min(bufferLength - bufferPosition, count);
    System.arraycopy(buffer, bufferPosition, target, offset, length);
    bufferPosition += length;
    return length;
  }

  private static final class Retained {
    private final ByteArrayOutputStream output = new ByteArrayOutputStream();
    private long limit;
    private long length;

    private Retained(long limit) {
      this.limit = limit;
    }

    private void limit(long limit) {
      this.limit = limit;
    }

    private void add(int value) {
      length++;
      if (limit == 0 || length <= limit) output.write(value);
    }

    private void add(byte[] bytes) {
      for (byte value : bytes) add(value & 255);
    }

    private byte[] bytes() {
      return output.toByteArray();
    }

    private Frame frame(long start, long maximum, LimitKind kind) {
      return new Frame(
          maximum > 0 && length > maximum ? new byte[0] : bytes(), start, length, maximum, kind);
    }
  }
}
