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

import io.fleak.zephflow.lib.commands.filedecode.LocalSpool;
import io.fleak.zephflow.lib.serdes.decode.DecodeLimits;
import io.fleak.zephflow.lib.serdes.decode.internal.BudgetCaptureStream;
import io.fleak.zephflow.lib.serdes.decode.internal.DecodeFlags;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

/** A bounded header probe; CEF validation can continue without retaining its body. */
final class SyslogPrefix implements AutoCloseable {
  private final long budget;
  private final boolean allowBom;
  private final DecodeFlags flags;
  private final Identifiers identifiers = new Identifiers();
  private final CharsetDecoder decoder =
      StandardCharsets.UTF_8
          .newDecoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT);
  private final ByteBuffer encoded = ByteBuffer.allocate(4);
  private final CharBuffer decoded = CharBuffer.allocate(2);
  private StringBuilder text = new StringBuilder();
  private LogRecognition.CefPrefix continuation;
  private LogRecognition.PrefixStatus status = LogRecognition.PrefixStatus.NEED_MORE;
  private long length;
  private long checkpoint = 1;
  private boolean first = true;
  private boolean blank = true;

  SyslogPrefix(DecodeLimits limits, boolean allowBom) {
    this(limits, allowBom, null);
  }

  SyslogPrefix(DecodeLimits limits, boolean allowBom, DecodeFlags flags) {
    this.flags = flags;
    this.allowBom = allowBom;
    budget = budget(limits);
  }

  static long budget(DecodeLimits limits) {
    long maximum = Math.max(limits.maxRecordBytes(), limits.maxDocumentBytes());
    return limits.maxRecordBytes() == 0 || limits.maxDocumentBytes() == 0
        ? Long.MAX_VALUE
        : maximum > Long.MAX_VALUE - BudgetCaptureStream.READ_AHEAD_SLACK
            ? Long.MAX_VALUE
            : maximum + BudgetCaptureStream.READ_AHEAD_SLACK;
  }

  boolean continuing() {
    return continuation != null;
  }

  boolean blank() {
    return blank && encoded.position() == 0;
  }

  LogRecognition.PrefixStatus status() {
    return status;
  }

  void accept(int value) {
    try {
      acceptByte(value);
    } catch (UncheckedIOException failure) {
      if (flags != null) flags.markRead(failure.getCause());
      throw failure;
    }
  }

  private void acceptByte(int value) {
    if (status != LogRecognition.PrefixStatus.NEED_MORE) {
      blank &= value == ' ' || value == '\t';
      return;
    }
    length++;
    if (value < 128 && encoded.position() == 0) {
      character((char) value);
    } else {
      encoded.put((byte) value);
      encoded.flip();
      decoded.clear();
      var result = decoder.decode(encoded, decoded, false);
      encoded.compact();
      if (result.isError()) {
        blank = false;
        conclude(LogRecognition.PrefixStatus.NO_MATCH);
        return;
      }
      decoded.flip();
      while (decoded.hasRemaining()) character(decoded.get());
    }
    if (continuation != null) {
      conclude(continuation.status(false));
    } else if (length >= checkpoint && encoded.position() == 0) {
      evaluate(false);
      checkpoint = length > Long.MAX_VALUE / 2 ? Long.MAX_VALUE : Math.min(budget, length * 2);
    }
    if (length >= budget && continuation == null && status == LogRecognition.PrefixStatus.NEED_MORE)
      conclude(LogRecognition.PrefixStatus.NO_MATCH);
  }

  private void character(char character) {
    if (first) {
      first = false;
      if (allowBom && character == '\uFEFF') return;
    }
    blank &= character == ' ' || character == '\t';
    if (continuation != null) continuation.accept(character);
    else text.append(character);
  }

  LogRecognition.PrefixStatus finish() {
    try {
      return finishLine();
    } catch (UncheckedIOException failure) {
      if (flags != null) flags.markRead(failure.getCause());
      throw failure;
    }
  }

  private LogRecognition.PrefixStatus finishLine() {
    if (status == LogRecognition.PrefixStatus.NEED_MORE) {
      if (encoded.position() != 0) conclude(LogRecognition.PrefixStatus.NO_MATCH);
      else if (continuation != null) conclude(continuation.status(true));
      else evaluate(true);
    }
    return status;
  }

  private void evaluate(boolean complete) {
    var result = LogRecognition.prefix(text.toString(), complete, identifiers);
    continuation = result.continuation();
    if (continuation != null) text = null;
    conclude(result.status());
  }

  private void conclude(LogRecognition.PrefixStatus result) {
    status = result;
    if (result != LogRecognition.PrefixStatus.NEED_MORE) {
      text = null;
      continuation = null;
      close();
    }
  }

  @Override
  public void close() {
    identifiers.close();
  }

  /** Sorted runs bound the identities retained while a structured header competes with CEF. */
  private static final class Identifiers implements LogRecognition.Identities, AutoCloseable {
    private static final int RUN_SIZE = 4096;
    private TreeSet<String> pending;
    private final List<Path> runs = new ArrayList<>();
    private LocalSpool spool;
    private long sequence;
    private boolean unique = true;

    @Override
    public boolean add(String identifier) {
      if (!unique) return false;
      if (pending == null) pending = new TreeSet<>();
      if (!pending.add(identifier)) return unique = false;
      if (pending.size() == RUN_SIZE) {
        try {
          flush();
        } catch (IOException failure) {
          throw new UncheckedIOException(failure);
        }
      }
      return unique;
    }

    @Override
    public boolean complete() {
      if (!unique || runs.isEmpty()) return unique;
      try {
        flush();
        Path combined = null;
        for (Path run : runs) {
          if (!unique) break;
          if (run != null) combined = combined == null ? run : merge(combined, run);
        }
        runs.clear();
        return unique;
      } catch (IOException failure) {
        throw new UncheckedIOException(failure);
      }
    }

    private void flush() throws IOException {
      if (pending == null || pending.isEmpty() || !unique) return;
      Path run = nextRun();
      try (var output = output(run)) {
        for (String identifier : pending) output.writeUTF(identifier);
      }
      pending.clear();
      int level = 0;
      while (unique && level < runs.size() && runs.get(level) != null) {
        run = merge(runs.set(level, null), run);
        level++;
      }
      if (level == runs.size()) runs.add(run);
      else runs.set(level, run);
    }

    private Path merge(Path first, Path second) throws IOException {
      Path merged = nextRun();
      try (var left = input(first);
          var right = input(second);
          var output = output(merged)) {
        String a = read(left);
        String b = read(right);
        while (a != null || b != null) {
          if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedIOException("Syslog recognition interrupted");
          }
          int order = a == null ? 1 : b == null ? -1 : a.compareTo(b);
          if (order == 0) {
            unique = false;
            break;
          }
          if (order < 0) {
            output.writeUTF(a);
            a = read(left);
          } else {
            output.writeUTF(b);
            b = read(right);
          }
        }
      }
      Files.delete(first);
      Files.delete(second);
      return merged;
    }

    private Path nextRun() {
      if (spool == null) spool = LocalSpool.create("auto-syslog-identifiers-");
      return spool.getPath().resolve("run-" + sequence++);
    }

    private static DataInputStream input(Path path) throws IOException {
      return new DataInputStream(new BufferedInputStream(Files.newInputStream(path)));
    }

    private static DataOutputStream output(Path path) throws IOException {
      return new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(path)));
    }

    private static String read(DataInputStream input) throws IOException {
      try {
        return input.readUTF();
      } catch (EOFException end) {
        return null;
      }
    }

    @Override
    public void close() {
      if (pending != null) pending.clear();
      runs.clear();
      if (spool != null) {
        spool.close();
        spool = null;
      }
    }
  }
}
