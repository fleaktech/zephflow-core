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
package io.fleak.zephflow.lib.commands.source;

import static io.fleak.zephflow.lib.TestUtils.deepJson;
import static io.fleak.zephflow.lib.TestUtils.onGridStack;
import static io.fleak.zephflow.lib.utils.MiscUtils.FIELD_NAME_RAW;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.api.structure.StringPrimitiveFleakData;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import io.fleak.zephflow.lib.serdes.decode.ByteInput;
import io.fleak.zephflow.lib.serdes.decode.DecodeLimits;
import io.fleak.zephflow.lib.serdes.decode.DecodeOutcome;
import io.fleak.zephflow.lib.serdes.decode.DecodeResult;
import io.fleak.zephflow.lib.serdes.decode.ErrorKind;
import io.fleak.zephflow.lib.serdes.decode.LimitKind;
import io.fleak.zephflow.lib.serdes.decode.RawSpan;
import io.fleak.zephflow.lib.serdes.decode.RecordCursor;
import io.fleak.zephflow.lib.serdes.decode.RecordDecoder;
import io.fleak.zephflow.lib.serdes.decode.config.AvroFormatConfig;
import io.fleak.zephflow.lib.serdes.decode.config.DecodingConfig;
import io.fleak.zephflow.lib.serdes.decode.config.DecompressionCodec;
import io.fleak.zephflow.lib.serdes.decode.config.FormatConfig;
import io.fleak.zephflow.lib.serdes.decode.config.FramingConfig;
import io.fleak.zephflow.lib.serdes.decode.config.JsonFormatConfig;
import io.fleak.zephflow.lib.serdes.decode.config.ParquetFormatConfig;
import io.fleak.zephflow.lib.serdes.decode.config.ProtobufFormatConfig;
import io.fleak.zephflow.lib.serdes.decode.config.TextFormatConfig;
import io.fleak.zephflow.lib.utils.BoundedLogCapture;
import io.fleak.zephflow.lib.utils.NestingDepth;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import java.util.zip.GZIPOutputStream;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class MessageDecodingConverterTest {

  private static final String RESEND =
      "the DLQ value is the message as received, so it can be sent again";
  private static final DecodingConfig JSON_OBJECT =
      new DecodingConfig(List.of(), new JsonFormatConfig(JsonFormatConfig.Mode.OBJECT));
  private static final DecodingConfig JSON_LINES =
      new DecodingConfig(List.of(), new JsonFormatConfig(JsonFormatConfig.Mode.LINES));

  private FleakCounter dataSize;
  private FleakCounter inputCount;
  private FleakCounter failures;
  private SourceExecutionContext<SerializedEvent> context;

  @BeforeEach
  void setUp() {
    dataSize = mock();
    inputCount = mock();
    failures = mock();
    context = new SourceExecutionContext<>(null, null, null, dataSize, inputCount, failures, null);
  }

  @Test
  void decodesOneRecord() {
    SerializedEvent message = message("{\"a\":1,\"__tag__\":{\"t\":\"x\"}}");

    ConvertedResult<SerializedEvent> result = convert(JSON_OBJECT, message);

    assertEquals(
        ConvertedResult.success(
            List.of(record(Map.of("a", 1, "__tag__", Map.of("t", "x")))), message),
        result);
    verify(dataSize).increase(message.value().length, Map.of("t", "x"));
    verify(inputCount).increase(1, Map.of("t", "x"));
    verifyNoInteractions(failures);
  }

  @Test
  void decodesSeveralRecordsInOrder() {
    SerializedEvent message = message("{\"a\":1}\n{\"a\":2}\n");

    ConvertedResult<SerializedEvent> result = convert(JSON_LINES, message);

    assertEquals(
        ConvertedResult.success(List.of(record(Map.of("a", 1)), record(Map.of("a", 2))), message),
        result);
    verify(inputCount).increase(2, Map.of());
  }

  @Test
  void emptyValueGivesNoRecords() {
    SerializedEvent message = new SerializedEvent(null, new byte[0], null);

    assertEquals(ConvertedResult.success(List.of(), message), convert(JSON_OBJECT, message));
    verify(dataSize).increase(0, Map.of());
    verify(inputCount).increase(0, Map.of());
    verifyNoInteractions(failures);
  }

  @Test
  void nullValueGivesNoRecordsWithoutDecoding() {
    SerializedEvent tombstone =
        new SerializedEvent("k".getBytes(StandardCharsets.UTF_8), null, null);
    RecordDecoder decoder = mock();

    ConvertedResult<SerializedEvent> result =
        new MessageDecodingConverter(
                decoder, JSON_OBJECT.format(), MessageDecodingConverter.Unit.MESSAGE)
            .convert(tombstone, context);

    assertEquals(ConvertedResult.success(List.of(), tombstone), result);
    verifyNoInteractions(decoder);
    verify(dataSize).increase(0, Map.of());
    verify(inputCount).increase(0, Map.of());
  }

  @Test
  void metadataAndKeyOverwriteRecordFields() {
    Map<String, String> metadata = new HashMap<>();
    metadata.put("a", "from metadata");
    metadata.put("kinesis_hash_key", null);
    SerializedEvent message =
        new SerializedEvent(
            "key".getBytes(StandardCharsets.UTF_8),
            "{\"a\":1,\"b\":2}\n{\"b\":3}".getBytes(StandardCharsets.UTF_8),
            metadata);

    ConvertedResult<SerializedEvent> result = convert(JSON_LINES, message);

    Map<String, FleakData> first = new HashMap<>();
    first.put("a", new StringPrimitiveFleakData("from metadata"));
    first.put("b", FleakData.wrap(2));
    first.put("kinesis_hash_key", new StringPrimitiveFleakData(null));
    first.put("__md_key", new StringPrimitiveFleakData("a2V5"));
    Map<String, FleakData> second = new HashMap<>(first);
    second.put("b", FleakData.wrap(3));
    assertEquals(
        ConvertedResult.success(
            List.of(new RecordFleakData(first), new RecordFleakData(second)), message),
        result);
  }

  @Test
  void keyWithoutMetadataIsNotMerged() {
    SerializedEvent message =
        new SerializedEvent(
            "key".getBytes(StandardCharsets.UTF_8),
            "{\"a\":1}".getBytes(StandardCharsets.UTF_8),
            null);

    assertEquals(
        ConvertedResult.success(List.of(record(Map.of("a", 1))), message),
        convert(JSON_OBJECT, message));
  }

  @Test
  void malformedRecordFailsTheWholeMessage() {
    SerializedEvent message = message("{\"a\":1}\nnot json\n{\"a\":3}\n");

    ConvertedResult<SerializedEvent> result;
    List<String> errors;
    try (BoundedLogCapture logs = new BoundedLogCapture(MessageDecodingConverter.class)) {
      result = convert(JSON_LINES, message);
      errors =
          logs.events().stream()
              .filter(e -> e.getLevel() == Level.ERROR)
              .map(e -> e.getMessage().getFormattedMessage())
              .toList();
    }

    assertEquals(
        List.of(
            "failed to deserialize event ("
                + message.value().length
                + " bytes): MALFORMED json message: JsonParseException"),
        errors);

    Throwable cause = result.error().getCause();
    assertEquals(
        new Failure(
            cause,
            "MALFORMED json message: JsonParseException\n"
                + "Action: check that the message is json as the source's decoding"
                + " says, and that its compression is set when the message is compressed, or fix"
                + " the producer that wrote it; "
                + RESEND
                + "\n"
                + trace(cause)
                + "\nrecordIndex 2, bytes 8-16",
            message),
        Failure.of(result));
    verify(dataSize).increase(message.value().length, Map.of());
    verify(failures).increase(Map.of());
    verify(inputCount, never()).increase(anyLong(), anyMap());
  }

  @Test
  void logOfAMessageThatDoesNotDecodeHoldsSizeFormatAndErrorClassButNoContent() {
    String payload = "payload" + UUID.randomUUID().toString().replace("-", "");
    DecodingConfig jsonArray =
        new DecodingConfig(List.of(), new JsonFormatConfig(JsonFormatConfig.Mode.ARRAY));
    SerializedEvent badLine =
        new SerializedEvent(
            payload.getBytes(StandardCharsets.UTF_8),
            ("{\"a\":1}\n" + payload + "\n").getBytes(StandardCharsets.UTF_8),
            Map.of("header", payload));
    SerializedEvent objectForArray = message("{\"id\":\"" + payload + "\"}");

    List<LogEvent> events =
        completeLogEventsOf(
            () -> {
              convert(JSON_LINES, badLine);
              LogManager.getLogger("unrelated-background-logger").trace("unrelated background log");
              convert(jsonArray, objectForArray);
            });
    List<String> output =
        events.stream().map(MessageDecodingConverterTest::completeLogOutput).toList();
    String converterLoggerName = MessageDecodingConverter.class.getName();
    List<String> converterOutput =
        events.stream()
            .filter(event -> converterLoggerName.equals(event.getLoggerName()))
            .map(MessageDecodingConverterTest::completeLogOutput)
            .toList();

    assertEquals(
        List.of(
            "failed to deserialize event ("
                + badLine.value().length
                + " bytes): MALFORMED json message: JsonParseException",
            "failed to deserialize event ("
                + objectForArray.value().length
                + " bytes): MALFORMED json message: IllegalArgumentException"),
        converterOutput);
    assertTrue(output.contains("unrelated background log"), output.toString());
    assertTrue(output.stream().noneMatch(line -> line.contains(payload)), output.toString());
  }

  /**
   * Every event logged at any level by any logger while {@code action} runs, with its error. The
   * appender sits on the root and on every logger that does not pass events up, so each event
   * reaches it once.
   */
  private static List<LogEvent> completeLogEventsOf(Runnable action) {
    LoggerContext loggerContext = (LoggerContext) LogManager.getContext(false);
    Configuration configuration = loggerContext.getConfiguration();
    List<LoggerConfig> loggerConfigs = new ArrayList<>(configuration.getLoggers().values());
    if (!loggerConfigs.contains(configuration.getRootLogger())) {
      loggerConfigs.add(configuration.getRootLogger());
    }
    Map<LoggerConfig, Level> originalLevels = new HashMap<>();
    List<LogEvent> events = new CopyOnWriteArrayList<>();
    AbstractAppender appender =
        new AbstractAppender(
            "complete-log-capture",
            null,
            PatternLayout.createDefaultLayout(),
            false,
            Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            events.add(event.toImmutable());
          }
        };
    appender.start();
    for (LoggerConfig loggerConfig : loggerConfigs) {
      originalLevels.put(loggerConfig, loggerConfig.getLevel());
      loggerConfig.setLevel(Level.ALL);
      if (loggerConfig.getParent() == null || !loggerConfig.isAdditive()) {
        loggerConfig.addAppender(appender, Level.ALL, null);
      }
    }
    loggerContext.updateLoggers();
    try {
      action.run();
    } finally {
      for (LoggerConfig loggerConfig : loggerConfigs) {
        loggerConfig.removeAppender(appender.getName());
        loggerConfig.setLevel(originalLevels.get(loggerConfig));
      }
      loggerContext.updateLoggers();
      appender.stop();
    }
    return List.copyOf(events);
  }

  private static String completeLogOutput(LogEvent event) {
    return event.getMessage().getFormattedMessage()
        + (event.getThrown() == null ? "" : "\n" + ExceptionUtils.getStackTrace(event.getThrown()));
  }

  @Test
  void corruptCompressionFailsTheMessage() {
    DecodingConfig gzipJson =
        new DecodingConfig(
            List.of(DecompressionCodec.GZIP), new JsonFormatConfig(JsonFormatConfig.Mode.OBJECT));
    SerializedEvent message =
        new SerializedEvent(null, new byte[] {0x1f, (byte) 0x8b, 8, 0, 1, 2, 3}, null);

    ConvertedResult<SerializedEvent> result = convert(gzipJson, message);

    Throwable cause = result.error().getCause();
    assertEquals(
        new Failure(
            cause,
            "CORRUPT_COMPRESSION json message: CorruptCompressionException\n"
                + "Action: check the source's compression setting against the message; otherwise"
                + " the producer wrote damaged compressed data, or bytes after its end; "
                + RESEND
                + "\n"
                + trace(cause),
            message),
        Failure.of(result));
  }

  @Test
  void failedOutcomeTextWithSeveralProblems() {
    Exception cause = new IllegalArgumentException("bad");
    RecordDecoder decoder =
        stub(
            new DecodeResult(
                List.of(record(Map.of("a", 1))),
                List.of(
                    new DecodeOutcome.Failed(
                        ErrorKind.MALFORMED, null, 3, new RawSpan(10, 15), cause, false),
                    new DecodeOutcome.Failed(
                        ErrorKind.MALFORMED, null, 4, new RawSpan(26, 3), cause, false),
                    new DecodeOutcome.Failed(
                        ErrorKind.MALFORMED, null, 5, new RawSpan(30, 3), cause, false))));
    SerializedEvent message = message("x");

    ConvertedResult<SerializedEvent> result =
        new MessageDecodingConverter(
                decoder, JSON_LINES.format(), MessageDecodingConverter.Unit.MESSAGE)
            .convert(message, context);

    assertEquals(
        new Failure(
            cause,
            "MALFORMED json message: IllegalArgumentException\n"
                + "Action: check that the message is json as the source's decoding"
                + " says, and that its compression is set when the message is compressed, or fix"
                + " the producer that wrote it; "
                + RESEND
                + "\n"
                + trace(cause)
                + "\nrecordIndex 3, bytes 10-25 (and 2 more problems)",
            message),
        Failure.of(result));
  }

  @Test
  void problemWithoutLocationNamesOnlyTheOthers() {
    Exception cause = new IllegalArgumentException("bad");
    RecordDecoder decoder =
        stub(
            new DecodeResult(
                List.of(),
                List.of(
                    new DecodeOutcome.Failed(
                        ErrorKind.CORRUPT_COMPRESSION, null, 0, null, cause, true),
                    new DecodeOutcome.Failed(
                        ErrorKind.MALFORMED, null, 1, RawSpan.toEnd(0), cause, false))));
    SerializedEvent message = message("x");

    ConvertedResult<SerializedEvent> result =
        new MessageDecodingConverter(
                decoder, JSON_LINES.format(), MessageDecodingConverter.Unit.MESSAGE)
            .convert(message, context);

    assertEquals(
        new Failure(
            cause,
            "CORRUPT_COMPRESSION json message: IllegalArgumentException\n"
                + "Action: check the source's compression setting against the message; otherwise"
                + " the producer wrote damaged compressed data, or bytes after its end; "
                + RESEND
                + "\n"
                + trace(cause)
                + "\nand 1 more problem",
            message),
        Failure.of(result));
  }

  @Test
  void openEndedSpanGivesOnlyTheIndex() {
    Exception cause = new IllegalArgumentException("bad");
    RecordDecoder decoder =
        stub(
            new DecodeResult(
                List.of(),
                List.of(
                    new DecodeOutcome.Failed(
                        ErrorKind.MALFORMED, null, 2, RawSpan.toEnd(5), cause, true))));
    SerializedEvent message = message("x");

    ConvertedResult<SerializedEvent> result =
        new MessageDecodingConverter(
                decoder, JSON_LINES.format(), MessageDecodingConverter.Unit.MESSAGE)
            .convert(message, context);

    assertEquals("recordIndex 2", Failure.of(result).dlqText().lines().toList().getLast());
  }

  @Test
  void limitsFailAMessageOverThem() {
    SerializedEvent message = message("{\"a\":\"0123456789\"}\n");

    ConvertedResult<SerializedEvent> result =
        new MessageDecodingConverter(
                JSON_LINES, MessageDecodingConverter.Unit.MESSAGE, new DecodeLimits(8, 0))
            .convert(message, context);

    assertEquals(
        new Failure(
            null,
            "OVERSIZED json message: maxRecordBytes\n"
                + "Action: this source sets maxRecordBytes from the task's heap, so give the task more"
                + " memory, or write smaller records; if records should be much smaller, check that"
                + " the source's format matches the message (a wrong format or framing, or an"
                + " unclosed csv quote, joins many records into one); "
                + RESEND
                + "\na record reached 18 bytes, over maxRecordBytes 8"
                + "\nrecordIndex 1, bytes 0-18",
            message),
        Failure.of(result));
  }

  @Test
  void decodesWithoutLimitsByDefault() {
    SerializedEvent message = message("{\"a\":\"0123456789\"}\n");

    assertEquals(
        ConvertedResult.success(List.of(record(Map.of("a", "0123456789"))), message),
        convert(JSON_LINES, message));
  }

  @Test
  void disabledErrorLogDoesNotDescribeTheMessage() {
    Logger logger = (Logger) LogManager.getLogger(MessageDecodingConverter.class);
    Level level = logger.getLevel();
    logger.setLevel(Level.OFF);
    try {
      SerializedEvent message = message("{");

      ConvertedResult<SerializedEvent> result =
          new MessageDecodingConverter(JSON_OBJECT, MessageDecodingConverter.Unit.MESSAGE)
              .convert(message, context, () -> fail("the message was described"));

      assertEquals(
          "MALFORMED json message: JsonEOFException",
          Failure.of(result).dlqText().lines().findFirst().orElseThrow());
    } finally {
      logger.setLevel(level);
    }
  }

  @Test
  void oversizedMultilineEvent() {
    DecodingConfig multiline =
        new DecodingConfig(
            List.of(), new TextFormatConfig(null, new FramingConfig.Multiline("^start", null, 2)));
    SerializedEvent message = message("start\na\nb\n");

    ConvertedResult<SerializedEvent> result = convert(multiline, message);

    assertEquals(
        new Failure(
            null,
            "OVERSIZED text message: maxLines\n"
                + "Action: raise maxLines in the source's decoding, or fix its multiline pattern if"
                + " events run together; "
                + RESEND
                + "\na multiline event has more than 2 lines (9 bytes)"
                + "\nrecordIndex 1, bytes 0-9",
            message),
        Failure.of(result));
    verify(failures).increase(Map.of());
  }

  static Stream<Arguments> oversizedKinds() {
    long mib = 1024 * 1024;
    FormatConfig json = JSON_OBJECT.format();
    FormatConfig avro = new AvroFormatConfig(AvroFormatConfig.Container.OCF, null);
    FormatConfig protobuf = new ProtobufFormatConfig("d", "m", ProtobufFormatConfig.Framing.SINGLE);
    return Stream.of(
        Arguments.of(
            json,
            LimitKind.MAX_CODEC_MEMORY_BYTES,
            128 * mib,
            200 * mib,
            "OVERSIZED json message: xz memory\n"
                + "Action: recompress the message with a smaller xz dictionary (the presets -0 to"
                + " -9 need at most 65 MiB); no setting raises this limit; "
                + RESEND
                + "\nxz needs 209715200 bytes of memory, over its limit of 134217728"),
        Arguments.of(
            json,
            LimitKind.MAX_CODEC_MEMORY_BYTES,
            64 * mib,
            200 * mib,
            "OVERSIZED json message: xz memory\n"
                + "Action: give the task more memory (xz may use half the heap, up to 128 MiB), or"
                + " recompress the message with a smaller xz dictionary (the presets -0 to -9 need"
                + " at most 65 MiB); "
                + RESEND
                + "\nxz needs 209715200 bytes of memory, over its limit of 67108864"),
        Arguments.of(
            avro,
            LimitKind.AVRO_XZ_MEMORY,
            128 * mib,
            200 * mib,
            "OVERSIZED avro message: avro xz memory\n"
                + "Action: rewrite the avro file with a lower xz level for its blocks (levels 0 to"
                + " 9 need at most 65 MiB); no setting raises this limit; "
                + RESEND
                + "\nan avro block's xz data needs 209715200 bytes of memory, over its limit of"
                + " 134217728"),
        Arguments.of(
            json,
            LimitKind.ZSTD_WINDOW,
            128 * mib,
            0,
            "OVERSIZED json message: zstd window\n"
                + "Action: compress the zstd data (the message, or an avro file's zstandard blocks)"
                + " without long mode, or with a window of 128 MiB or less (--long=27); no setting"
                + " raises this limit; "
                + RESEND
                + "\nzstd data needs a window over 134217728 bytes"),
        Arguments.of(
            json,
            LimitKind.NATIVE_MEMORY,
            0,
            0,
            "OVERSIZED json message: zstd native memory\n"
                + "Action: the worker ran out of memory outside the Java heap: give the worker more"
                + " memory or run fewer tasks on it; if it was momentary, "
                + RESEND
                + "\nzstd could not allocate native memory"),
        Arguments.of(
            new ParquetFormatConfig(),
            LimitKind.HEAP_SHARE,
            100,
            200,
            "OVERSIZED parquet message: parquet heap share\n"
                + "Action: give the task more memory, or write the file with smaller row groups or"
                + " rows (fewer row groups or columns if the footer is too large); "
                + RESEND
                + "\nparquet needs 200 bytes, over its share of the heap, 100"),
        Arguments.of(
            protobuf,
            LimitKind.FORMAT_MAXIMUM,
            100,
            200,
            "OVERSIZED protobuf message: format maximum\n"
                + "Action: write the file in smaller pieces (avro: smaller blocks; protobuf:"
                + " smaller messages; parquet: a smaller footer); no setting raises this limit; "
                + RESEND
                + "\na protobuf message reached 200 bytes, over the 100 bytes the decoder can hold"
                + " in one piece"));
  }

  @ParameterizedTest
  @MethodSource("oversizedKinds")
  void oversizedText(FormatConfig format, LimitKind limit, long value, long size, String text) {
    SerializedEvent message = message("x");

    ConvertedResult<SerializedEvent> result =
        new MessageDecodingConverter(
                stub(oversized(limit, value, size)), format, MessageDecodingConverter.Unit.MESSAGE)
            .convert(message, context);

    assertEquals(new Failure(null, text + "\nrecordIndex 1", message), Failure.of(result));
  }

  @Test
  void decodesWithoutLimits() {
    RecordDecoder decoder = mock();
    when(decoder.decodeAll(any(), any())).thenReturn(new DecodeResult(List.of(), List.of()));
    SerializedEvent message = message("x");

    new MessageDecodingConverter(
            decoder, JSON_OBJECT.format(), MessageDecodingConverter.Unit.MESSAGE)
        .convert(message, context);

    verify(decoder).decodeAll(same(message.value()), eq(DecodeLimits.UNLIMITED));
  }

  @Test
  void decoderExceptionIsReadFailure() {
    UncheckedIOException cause = new UncheckedIOException(new IOException("boom"));
    RecordDecoder decoder = mock();
    when(decoder.decodeAll(any(), any())).thenThrow(cause);
    SerializedEvent message = message("x");

    ConvertedResult<SerializedEvent> result =
        new MessageDecodingConverter(
                decoder, JSON_OBJECT.format(), MessageDecodingConverter.Unit.MESSAGE)
            .convert(message, context);

    assertEquals(
        new Failure(
            cause,
            "READ_FAILURE json message: IOException\n"
                + "Action: the source could not process the message (the error says why); if"
                + " every message fails like this, check the source's decoding; "
                + RESEND
                + "\n"
                + trace(cause),
            message),
        Failure.of(result));
    verify(dataSize).increase(1, Map.of());
    verify(failures).increase(Map.of());
  }

  @Test
  void fileTexts() {
    Exception cause = new IllegalArgumentException("bad");
    SerializedEvent message = message("x");
    MessageDecodingConverter.Unit file = MessageDecodingConverter.Unit.FILE;

    assertEquals(
        new Failure(
            cause,
            "MALFORMED json file: IllegalArgumentException\n"
                + "Action: check that the file is json as the source's decoding"
                + " says, and that its compression is set when the file is compressed; fix the"
                + " file and run the job again\n"
                + trace(cause)
                + "\nrecordIndex 1",
            message),
        Failure.of(
            new MessageDecodingConverter(
                    stub(failed(ErrorKind.MALFORMED, cause)), JSON_OBJECT.format(), file)
                .convert(message, context)));
    assertEquals(
        new Failure(
            cause,
            "CORRUPT_COMPRESSION json file: IllegalArgumentException\n"
                + "Action: check the source's compression setting against the file; otherwise the"
                + " file holds damaged compressed data, or bytes after its end; fix the file and"
                + " run the job again\n"
                + trace(cause)
                + "\nrecordIndex 1",
            message),
        Failure.of(
            new MessageDecodingConverter(
                    stub(failed(ErrorKind.CORRUPT_COMPRESSION, cause)), JSON_OBJECT.format(), file)
                .convert(message, context)));

    assertEquals(
        new Failure(
            null,
            "OVERSIZED json file: zstd window\n"
                + "Action: compress the zstd data (the file, or an avro file's zstandard blocks)"
                + " without long mode, or with a window of 128 MiB or less (--long=27); no setting"
                + " raises this limit; fix the file and run the job again\n"
                + "zstd data needs a window over 134217728 bytes\n"
                + "recordIndex 1",
            message),
        Failure.of(
            new MessageDecodingConverter(
                    stub(oversized(LimitKind.ZSTD_WINDOW, 128 * 1024 * 1024, 0)),
                    JSON_OBJECT.format(),
                    file)
                .convert(message, context)));

    RuntimeException thrown = new RuntimeException("boom");
    RecordDecoder throwing = mock();
    when(throwing.decodeAll(any(), any())).thenThrow(thrown);
    ConvertedResult<SerializedEvent> readFailure =
        new MessageDecodingConverter(throwing, JSON_OBJECT.format(), file)
            .convert(message, context);
    assertEquals(
        new Failure(
            thrown,
            "READ_FAILURE json file: RuntimeException\n"
                + "Action: the source could not process the file (the error says why); check the"
                + " source's decoding, fix the file and run the job again\n"
                + trace(thrown),
            message),
        Failure.of(readFailure));
  }

  /** A failed result, with the parts of its {@link MessageDecodeException} that matter. */
  private record Failure(Throwable cause, String dlqText, SerializedEvent sourceRecord) {
    static Failure of(ConvertedResult<SerializedEvent> result) {
      assertNull(result.transformedData());
      MessageDecodeException error = (MessageDecodeException) result.error();
      assertEquals(error.getDlqText().lines().findFirst().orElseThrow(), error.getMessage());
      return new Failure(error.getCause(), error.getDlqText(), result.sourceRecord());
    }
  }

  private ConvertedResult<SerializedEvent> convert(DecodingConfig config, SerializedEvent message) {
    return new MessageDecodingConverter(config, MessageDecodingConverter.Unit.MESSAGE)
        .convert(message, context);
  }

  private static SerializedEvent message(String value) {
    return new SerializedEvent(null, value.getBytes(StandardCharsets.UTF_8), null);
  }

  private static RecordFleakData record(Map<String, Object> fields) {
    return (RecordFleakData) FleakData.wrap(fields);
  }

  private static DecodeResult failed(ErrorKind kind, Exception cause) {
    return new DecodeResult(
        List.of(), List.of(new DecodeOutcome.Failed(kind, null, 1, null, cause, false)));
  }

  private static DecodeResult oversized(LimitKind limit, long value, long size) {
    return new DecodeResult(
        List.of(),
        List.of(new DecodeOutcome.Oversized(1, 1, null, limit, value, size, new byte[0], true)));
  }

  private static String trace(Throwable error) {
    return ExceptionUtils.getStackTrace(error).stripTrailing();
  }

  private static RecordDecoder stub(DecodeResult result) {
    return new RecordDecoder() {
      @Override
      public RecordCursor open(ByteInput input, DecodeLimits limits) {
        throw new UnsupportedOperationException();
      }

      @Override
      public DecodeResult decodeAll(byte[] bytes, DecodeLimits limits) {
        return result;
      }
    };
  }

  @Test
  void textWithoutCompressionRefusesAGzipMessage() throws IOException {
    MessageDecodingConverter converter =
        new MessageDecodingConverter(
            Decodings.uncompressed(Decodings.TEXT), MessageDecodingConverter.Unit.MESSAGE);

    SerializedEvent message = new SerializedEvent(null, gzip("x"), null);

    ConvertedResult<SerializedEvent> result = converter.convert(message, context);

    Throwable cause = result.error().getCause();
    assertEquals(
        new Failure(
            cause,
            "MALFORMED text message: UndeclaredCompressionException\n"
                + "Action: check that the message is text as the source's decoding"
                + " says, and that its compression is set when the message is compressed, or fix"
                + " the producer that wrote it; "
                + RESEND
                + "\n"
                + trace(cause)
                + "\nrecordIndex 1",
            message),
        Failure.of(result));
  }

  @Test
  void textWithAutoCompressionReadsAGzipMessage() throws IOException {
    MessageDecodingConverter converter =
        new MessageDecodingConverter(
            Decodings.autoCompression(Decodings.TEXT), MessageDecodingConverter.Unit.MESSAGE);

    SerializedEvent message = new SerializedEvent(null, gzip("x"), null);

    assertEquals(
        ConvertedResult.success(List.of(record(Map.of(FIELD_NAME_RAW, "x"))), message),
        converter.convert(message, context));
  }

  private static byte[] gzip(String text) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (GZIPOutputStream gzip = new GZIPOutputStream(out)) {
      gzip.write(text.getBytes(StandardCharsets.UTF_8));
    }
    return out.toByteArray();
  }

  @Test
  void aMessageNestedDeeperThan128LevelsFailsToDecodeAndSaysWhy() {
    ConvertedResult<SerializedEvent> result = convert(JSON_OBJECT, message(deepJson(129)));

    Failure failure = Failure.of(result);
    assertInstanceOf(NestingDepth.RecordTooDeepException.class, failure.cause());
    assertEquals(
        "MALFORMED json message: RecordTooDeepException",
        failure.dlqText().lines().findFirst().orElseThrow());
    verify(failures).increase(Map.of());
    verify(inputCount, never()).increase(anyLong(), anyMap());
  }

  @Test
  void aMessageAsDeepAsTheTicketsFailsToDecodeOnTheGridStack() throws Throwable {
    SerializedEvent message = message(deepJson(990));

    ConvertedResult<SerializedEvent> result = onGridStack(() -> convert(JSON_OBJECT, message));

    assertNotNull(Failure.of(result).cause());
    verify(inputCount, never()).increase(anyLong(), anyMap());
  }
}
