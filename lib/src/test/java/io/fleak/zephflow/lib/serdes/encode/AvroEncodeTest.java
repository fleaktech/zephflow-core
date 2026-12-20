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
package io.fleak.zephflow.lib.serdes.encode;

import static io.fleak.zephflow.lib.serdes.encode.EncodeTestSupport.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fleak.zephflow.api.ConfigurationIssue;
import io.fleak.zephflow.api.ConfigurationPath;
import io.fleak.zephflow.api.ConfigurationValidationException;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.azureblobsink.AzureBlobSinkConfigValidator;
import io.fleak.zephflow.lib.commands.sink.BlobFileWriter;
import io.fleak.zephflow.lib.serdes.decode.DecodeResult;
import io.fleak.zephflow.lib.serdes.decode.config.DecodingConfig;
import io.fleak.zephflow.lib.serdes.encode.WriterCapability.Unit;
import io.fleak.zephflow.lib.utils.JsonUtils;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.avro.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class AvroEncodeTest {

  private static final String SCHEMA =
      """
      {"type":"record","name":"Event","fields":[
        {"name":"id","type":"long"},
        {"name":"name","type":"string"},
        {"name":"score","type":["null","double"],"default":null},
        {"name":"tags","type":{"type":"array","items":"string"}},
        {"name":"level","type":{"type":"enum","name":"Level","symbols":["INFO","WARN"]}},
        {"name":"attrs","type":{"type":"map","values":"long"}},
        {"name":"source","type":"string","default":"unknown"},
        {"name":"inner","type":["null",{"type":"record","name":"Inner","fields":[
          {"name":"count","type":"int"}]}],"default":null}
      ]}""";

  private static final String LOGICAL_SCHEMA =
      """
      {"type":"record","name":"Typed","fields":[
        {"name":"millis","type":{"type":"long","logicalType":"timestamp-millis"}},
        {"name":"micros","type":{"type":"long","logicalType":"timestamp-micros"}},
        {"name":"nanos","type":{"type":"long","logicalType":"timestamp-nanos"}},
        {"name":"day","type":{"type":"int","logicalType":"date"}},
        {"name":"timeMicros","type":{"type":"long","logicalType":"time-micros"}},
        {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}},
        {"name":"id","type":{"type":"fixed","name":"Id","size":16,"logicalType":"uuid"}},
        {"name":"blob","type":"bytes"},
        {"name":"ratio","type":"float"}
      ]}""";

  private static final WriterCapability AZURE_BLOB = AzureBlobSinkConfigValidator.CAPABILITY;

  @TempDir Path dir;

  @Test
  void ocfFilesReadBackAsTheRecordsOnEveryFileSink() throws Exception {
    List<RecordFleakData> records =
        List.of(
            json(
                "{\"id\":1,\"name\":\"a\",\"score\":1.5,\"tags\":[\"x\"],\"level\":\"WARN\","
                    + "\"attrs\":{\"k\":7},\"source\":\"app\",\"inner\":{\"count\":3}}"),
            json(
                "{\"id\":2,\"name\":\"b\",\"tags\":[],\"level\":\"INFO\",\"attrs\":{},"
                    + "\"notInSchema\":true}"));
    DecodeResult expected =
        new DecodeResult(
            List.of(
                json(
                    "{\"id\":1,\"name\":\"a\",\"score\":1.5,\"tags\":[\"x\"],\"level\":\"WARN\","
                        + "\"attrs\":{\"k\":7},\"source\":\"app\",\"inner\":{\"count\":3}}"),
                json(
                    "{\"id\":2,\"name\":\"b\",\"tags\":[],\"level\":\"INFO\",\"attrs\":{},"
                        + "\"source\":\"unknown\"}")),
            List.of());
    for (WriterCapability sink : List.of(S3, AZURE_BLOB)) {
      for (String schema : List.of(SCHEMA, quoted(SCHEMA))) {
        BlobFileWriter<RecordFleakData> writer = EncodingCompiler.fileWriter(avro(schema), sink);
        assertEquals("avro", writer.getFileExtension());
        assertEquals(expected, decodeFiles(OCF, writeFiles(writer, records, dir)));
      }
    }
  }

  @Test
  void logicalTypesTakeEpochMillisecondsAndIsoTextAndReadBackAsTheReaderGivesThem()
      throws Exception {
    BlobFileWriter<RecordFleakData> writer = EncodingCompiler.fileWriter(avro(LOGICAL_SCHEMA), S3);
    String readBack =
        "{\"millis\":1765000000123,\"micros\":1765000000123,\"nanos\":1765000000123,"
            + "\"day\":20435,\"timeMicros\":3723004,\"amount\":\"12.50\","
            + "\"id\":\"123e4567-e89b-12d3-a456-426614174000\",\"blob\":\"AQID\",\"ratio\":0.5}";
    List<RecordFleakData> records =
        List.of(
            json(readBack),
            json(
                "{\"millis\":\"2025-12-06T05:46:40.123Z\",\"micros\":\"2025-12-06T05:46:40.123Z\","
                    + "\"nanos\":\"2025-12-06T05:46:40.123Z\",\"day\":\"2025-12-13\","
                    + "\"timeMicros\":\"01:02:03.004\",\"amount\":12.5,"
                    + "\"id\":\"123e4567-e89b-12d3-a456-426614174000\",\"blob\":\"AQID\","
                    + "\"ratio\":0.5}"));
    assertEquals(
        new DecodeResult(List.of(json(readBack), json(readBack)), List.of()),
        decodeFiles(OCF, writeFiles(writer, records, dir)));
  }

  @Test
  void aUnionTakesTheBranchOfTheValuesOwnTypeBeforeTheFirstThatFits() throws Exception {
    String schema =
        "{\"type\":\"record\",\"name\":\"u\",\"fields\":["
            + "{\"name\":\"real\",\"type\":[\"null\",\"float\",\"double\"]},"
            + "{\"name\":\"whole\",\"type\":[\"null\",\"long\",\"double\"]},"
            + "{\"name\":\"text\",\"type\":[\"null\",\"double\",\"string\"]}]}";
    BlobFileWriter<RecordFleakData> writer = EncodingCompiler.fileWriter(avro(schema), S3);
    List<RecordFleakData> records = List.of(json("{\"real\":0.1,\"whole\":2.0,\"text\":\"NaN\"}"));

    assertEquals(
        new DecodeResult(records, List.of()), decodeFiles(OCF, writeFiles(writer, records, dir)));
  }

  @Test
  void timeMicrosFromIsoTextKeepsItsMicroseconds() {
    Schema schema =
        new Schema.Parser()
            .parse(
                "{\"type\":\"record\",\"name\":\"t\",\"fields\":[{\"name\":\"at\",\"type\":"
                    + "{\"type\":\"long\",\"logicalType\":\"time-micros\"}}]}");

    assertEquals(
        3_723_004_005L, AvroValues.toRecord(Map.of("at", "01:02:03.004005"), schema).get("at"));
  }

  @Test
  void aDoubleBeyondFloatRangeIsRefused() {
    Schema schema =
        new Schema.Parser()
            .parse(
                "{\"type\":\"record\",\"name\":\"f\",\"fields\":[{\"name\":\"x\",\"type\":\"float\"}]}");

    assertEquals(
        "field x: out of range for float, got 1.0E300",
        assertThrows(
                IllegalArgumentException.class,
                () -> AvroValues.toRecord(Map.of("x", 1e300), schema))
            .getMessage());
  }

  static Stream<Arguments> recordsThatCannotBeWritten() {
    return Stream.of(
        Arguments.of("{\"name\":\"a\",\"tags\":[],\"level\":\"INFO\",\"attrs\":{}}", "id"),
        Arguments.of(
            "{\"id\":1.5,\"name\":\"a\",\"tags\":[],\"level\":\"INFO\",\"attrs\":{}}", "id"),
        Arguments.of("{\"id\":1,\"name\":2,\"tags\":[],\"level\":\"INFO\",\"attrs\":{}}", "name"),
        Arguments.of(
            "{\"id\":1,\"name\":\"a\",\"tags\":[],\"level\":\"DEBUG\",\"attrs\":{}}", "level"),
        Arguments.of(
            "{\"id\":1,\"name\":\"a\",\"tags\":[3],\"level\":\"INFO\",\"attrs\":{}}", "tags[0]"),
        Arguments.of(
            "{\"id\":1,\"name\":\"a\",\"tags\":[],\"level\":\"INFO\",\"attrs\":{\"k\":\"v\"}}",
            "attrs.k"),
        Arguments.of(
            "{\"id\":1,\"name\":\"a\",\"tags\":[],\"level\":\"INFO\",\"attrs\":{},"
                + "\"inner\":{\"count\":\"x\"}}",
            "inner"));
  }

  @ParameterizedTest
  @MethodSource("recordsThatCannotBeWritten")
  void aRecordThatDoesNotFitTheSchemaFailsOnItsOwnNamingTheField(String record, String field) {
    BlobFileWriter<RecordFleakData> writer = EncodingCompiler.fileWriter(avro(SCHEMA), S3);
    IllegalArgumentException failure =
        assertThrows(IllegalArgumentException.class, () -> writer.validateRecord(json(record)));
    assertTrue(failure.getMessage().startsWith("field " + field + ": "), failure::getMessage);
  }

  @Test
  void aRecordThatFitsTheSchemaPassesValidation() throws Exception {
    EncodingCompiler.fileWriter(avro(SCHEMA), S3)
        .validateRecord(
            json("{\"id\":1,\"name\":\"a\",\"tags\":[],\"level\":\"INFO\",\"attrs\":{}}"));
  }

  @Test
  void aNullRecordFails() {
    BlobFileWriter<RecordFleakData> writer = EncodingCompiler.fileWriter(avro(SCHEMA), S3);
    assertEquals(
        "Record cannot be null",
        assertThrows(IllegalArgumentException.class, () -> writer.validateRecord(null))
            .getMessage());
  }

  static Stream<Arguments> refusals() {
    WriterCapability oneRecord =
        new WriterCapability(
            "testsink", Unit.ONE_RECORD, Set.of("avro"), Set.of(), false, Set.of());
    return Stream.of(
        Arguments.of(
            S3,
            "{\"format\":{\"type\":\"avro\",\"container\":\"datum\",\"schema\":" + SCHEMA + "}}",
            "s3sink: avro container datum holds one record and s3sink writes files of many"
                + " records; use container ocf",
            ConfigurationPath.of("format", "container")),
        Arguments.of(
            S3,
            "{\"format\":{\"type\":\"avro\",\"schema\":" + SCHEMA + "}}",
            "s3sink: avro format needs a container; use ocf when writing",
            ConfigurationPath.of("format", "container")),
        Arguments.of(
            S3,
            "{\"format\":{\"type\":\"avro\",\"container\":\"ocf\"}}",
            "s3sink: avro option schema is required when writing",
            ConfigurationPath.of("format", "schema")),
        Arguments.of(
            S3,
            "{\"format\":{\"type\":\"avro\",\"container\":\"ocf\",\"schema\":null}}",
            "s3sink: avro option schema is required when writing",
            ConfigurationPath.of("format", "schema")),
        Arguments.of(
            S3,
            "{\"format\":{\"type\":\"avro\",\"container\":\"ocf\",\"schema\":5}}",
            "s3sink: avro option schema must be an avro record schema, as a JSON object or a"
                + " string holding one",
            ConfigurationPath.of("format", "schema")),
        Arguments.of(
            S3,
            "{\"format\":{\"type\":\"avro\",\"container\":\"ocf\",\"schema\":"
                + "{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[\"A\"]}}}",
            "s3sink: avro option schema is not a valid avro record schema: the top-level type is"
                + " enum, not record",
            ConfigurationPath.of("format", "schema")),
        Arguments.of(
            S3,
            "{\"format\":{\"type\":\"avro\",\"container\":\"ocf\",\"schema\":\"string\"}}",
            "s3sink: avro option schema must be an avro record schema, as a JSON object or a"
                + " string holding one",
            ConfigurationPath.of("format", "schema")),
        Arguments.of(
            S3,
            "{\"format\":{\"type\":\"avro\",\"container\":\"ocf\",\"schema\":{\"type\":\"record\"}}}",
            "s3sink: avro option schema is not a valid avro record schema: No name in schema:"
                + " {\"type\":\"record\"}",
            ConfigurationPath.of("format", "schema")),
        Arguments.of(
            S3,
            "{\"format\":{\"type\":\"avro\",\"container\":\"ocf\",\"schema\":{\"type\":\"record\","
                + "\"name\":\"e\",\"fields\":[{\"name\":\"id\",\"type\":\"int\",\"default\":\"x\"}]}}}",
            "s3sink: avro option schema is not a valid avro record schema: Invalid default for field id:"
                + " \"x\" not a \"int\"",
            ConfigurationPath.of("format", "schema")),
        Arguments.of(
            S3,
            "{\"compression\":[\"gzip\"],\"format\":{\"type\":\"avro\",\"container\":\"ocf\","
                + "\"schema\":"
                + SCHEMA
                + "}}",
            "s3sink: avro cannot be combined with compression; an object container file"
                + " compresses its own blocks",
            ConfigurationPath.of("compression")),
        Arguments.of(
            KAFKA,
            "{\"format\":{\"type\":\"avro\",\"container\":\"ocf\",\"schema\":" + SCHEMA + "}}",
            "kafkasink cannot write avro",
            ConfigurationPath.of("format", "type")),
        Arguments.of(
            oneRecord,
            "{\"format\":{\"type\":\"avro\",\"container\":\"ocf\",\"schema\":" + SCHEMA + "}}",
            "testsink: an avro object container file holds many records per unit and testsink"
                + " writes one record per unit",
            ConfigurationPath.of("format", "type")));
  }

  @ParameterizedTest
  @MethodSource("refusals")
  void configErrorsNameTheSinkAndTheOption(
      WriterCapability sink, String json, String message, ConfigurationPath path) {
    ConfigurationValidationException failure =
        assertThrows(
            ConfigurationValidationException.class,
            () -> EncodingCompiler.validate(encoding(json), sink));
    assertEquals(message, failure.getMessage());
    assertEquals(path, failure.issues().stream().map(ConfigurationIssue::path).findFirst().get());
  }

  private static final DecodingConfig OCF =
      decoding("[]", "{\"type\":\"avro\",\"container\":\"ocf\"}");

  private static EncodingConfig avro(String schema) {
    return encoding(
        "{\"format\":{\"type\":\"avro\",\"container\":\"ocf\",\"schema\":" + schema + "}}");
  }

  private static String quoted(String json) {
    return JsonUtils.toJsonString(json);
  }
}
