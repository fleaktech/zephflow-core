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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class AvroValuesTest {

  private static final String DECIMAL_BYTES =
      "{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":4,\"scale\":2}";
  private static final String DECIMAL_FIXED =
      "{\"type\":\"fixed\",\"name\":\"d\",\"size\":4,\"logicalType\":\"decimal\","
          + "\"precision\":8,\"scale\":2}";
  private static final String UUID_FIXED =
      "{\"type\":\"fixed\",\"name\":\"u\",\"size\":16,\"logicalType\":\"uuid\"}";

  static Stream<Arguments> convertedValues() {
    return Stream.of(
        Arguments.of("\"boolean\"", true, true),
        Arguments.of("\"int\"", (short) 7, 7),
        Arguments.of("\"int\"", (byte) 7, 7),
        Arguments.of("\"long\"", BigInteger.valueOf(7), 7L),
        Arguments.of("\"long\"", 2.0, 2L),
        Arguments.of("\"float\"", 1.5, 1.5f),
        Arguments.of("\"double\"", "Infinity", Double.POSITIVE_INFINITY),
        Arguments.of("\"double\"", "-Infinity", Double.NEGATIVE_INFINITY),
        Arguments.of("\"double\"", "NaN", Double.NaN),
        Arguments.of("{\"type\":\"int\",\"logicalType\":\"date\"}", 20435, 20435),
        Arguments.of("{\"type\":\"int\",\"logicalType\":\"time-millis\"}", 3723004, 3723004),
        Arguments.of("{\"type\":\"int\",\"logicalType\":\"time-millis\"}", "01:02:03.004", 3723004),
        Arguments.of("{\"type\":\"long\",\"logicalType\":\"time-micros\"}", 3723004L, 3723004000L),
        Arguments.of(
            "{\"type\":\"long\",\"logicalType\":\"local-timestamp-millis\"}",
            "2025-12-06T05:46:40.123",
            1765000000123L),
        Arguments.of(
            "{\"type\":\"long\",\"logicalType\":\"local-timestamp-micros\"}",
            "2025-12-06T05:46:40.123Z",
            1765000000123000L),
        Arguments.of(
            "{\"type\":\"long\",\"logicalType\":\"local-timestamp-nanos\"}",
            1765000000123L,
            1765000000123000000L),
        Arguments.of(DECIMAL_BYTES, 12.5, ByteBuffer.wrap(BigInteger.valueOf(1250).toByteArray())),
        Arguments.of(
            DECIMAL_FIXED,
            "-1.25",
            fixed(DECIMAL_FIXED, new byte[] {(byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0x83})),
        Arguments.of(
            "{\"type\":\"fixed\",\"name\":\"f\",\"size\":3}",
            "AQID",
            fixed("{\"type\":\"fixed\",\"name\":\"f\",\"size\":3}", new byte[] {1, 2, 3})),
        Arguments.of("[\"null\",\"int\",\"float\"]", 1.5f, 1.5f),
        Arguments.of("[\"null\",\"string\",\"boolean\"]", false, false),
        Arguments.of("[\"null\",\"double\",\"int\"]", 3, 3),
        Arguments.of("[\"null\",\"double\",\"long\"]", BigInteger.TEN, 10L),
        Arguments.of(
            "[\"null\",\"string\",{\"type\":\"map\",\"values\":\"int\"}]", Map.of(), Map.of()),
        Arguments.of("\"null\"", null, null));
  }

  @ParameterizedTest
  @MethodSource("convertedValues")
  void convertsAValueFollowingTheSchema(String type, Object value, Object expected) {
    assertEquals(expected, convert(type, value));
  }

  @Test
  void aMissingFieldThatIsNotNullableTakesItsDefault() {
    Schema schema =
        new Schema.Parser()
            .parse(
                "{\"type\":\"record\",\"name\":\"r\",\"fields\":"
                    + "[{\"name\":\"v\",\"type\":\"int\",\"default\":4}]}");

    assertEquals(4, AvroValues.toRecord(Map.of(), schema).get("v"));
  }

  static Stream<Arguments> refusedValues() {
    String longText = "x".repeat(41);
    return Stream.of(
        Arguments.of("\"int\"", null, "a value is required"),
        Arguments.of("[\"string\",\"int\"]", null, "a value is required"),
        Arguments.of("\"null\"", 1, "expected null"),
        Arguments.of("\"boolean\"", "yes", "expected a boolean, got text 'yes'"),
        Arguments.of(
            "\"int\"", 3_000_000_000L, "expected a whole number in int range, got 3000000000"),
        Arguments.of("\"long\"", 1.5, "expected a whole number in range, got 1.5"),
        Arguments.of("\"long\"", true, "expected a whole number, got boolean true"),
        Arguments.of(
            "{\"type\":\"long\",\"logicalType\":\"timestamp-nanos\"}",
            Long.MAX_VALUE,
            "the value is out of range for long"),
        Arguments.of(
            "{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}",
            "2025-12-06T05:46:40",
            "expected epoch milliseconds or an ISO-8601 timestamp, got '2025-12-06T05:46:40'"),
        Arguments.of(
            "{\"type\":\"long\",\"logicalType\":\"local-timestamp-millis\"}",
            "soon",
            "expected epoch milliseconds or an ISO-8601 timestamp, got 'soon'"),
        Arguments.of(
            "{\"type\":\"int\",\"logicalType\":\"date\"}",
            "13/12/2025",
            "expected days since 1970-01-01 or an ISO date, got '13/12/2025'"),
        Arguments.of(
            "{\"type\":\"int\",\"logicalType\":\"time-millis\"}",
            "noon",
            "expected milliseconds since midnight or an ISO time, got 'noon'"),
        Arguments.of("\"double\"", List.of(), "expected a number, got an array"),
        Arguments.of("\"double\"", "abc", "expected a number, got text 'abc'"),
        Arguments.of("\"string\"", 1, "expected text, got number 1"),
        Arguments.of("\"string\"", new Object(), "expected text, got Object"),
        Arguments.of(
            "\"int\"", longText, "expected a whole number, got text '" + "x".repeat(40) + "…'"),
        Arguments.of(
            "{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[\"A\"]}",
            "B",
            "expected one of [A], got text 'B'"),
        Arguments.of(
            "{\"type\":\"array\",\"items\":\"int\"}", Map.of(), "expected an array, got an object"),
        Arguments.of(
            "{\"type\":\"map\",\"values\":\"int\"}", List.of(), "expected an object, got an array"),
        Arguments.of(
            "{\"type\":\"record\",\"name\":\"n\",\"fields\":[]}",
            "x",
            "expected an object, got text 'x'"),
        Arguments.of("\"bytes\"", "!!!", "expected base64 text"),
        Arguments.of("\"bytes\"", 1, "expected base64 text, got number 1"),
        Arguments.of(
            "{\"type\":\"fixed\",\"name\":\"f\",\"size\":2}", "AQID", "expected 2 bytes, got 3"),
        Arguments.of(UUID_FIXED, 1, "expected a uuid, got number 1"),
        Arguments.of(UUID_FIXED, "not-a-uuid", "expected a uuid, got 'not-a-uuid'"),
        Arguments.of(DECIMAL_BYTES, "x", "expected a decimal number, got 'x'"),
        Arguments.of(DECIMAL_BYTES, true, "expected a decimal number, got boolean true"),
        Arguments.of(DECIMAL_BYTES, "1.234", "expected at most 2 decimal places, got 1.234"),
        Arguments.of(DECIMAL_BYTES, "123.45", "expected at most 4 digits, got 123.45"),
        Arguments.of(
            "[\"null\",\"int\",\"boolean\"]",
            "x",
            "fits no branch of the union: field v: expected a whole number, got text 'x';"
                + " field v: expected a boolean, got text 'x'"));
  }

  @ParameterizedTest
  @MethodSource("refusedValues")
  void refusesAValueThatDoesNotFitNamingTheField(String type, Object value, String reason) {
    IllegalArgumentException failure =
        assertThrows(IllegalArgumentException.class, () -> convert(type, value));

    assertEquals("field v: " + reason, failure.getMessage());
  }

  private static Object convert(String type, Object value) {
    Schema schema =
        new Schema.Parser()
            .parse(
                "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"v\",\"type\":"
                    + type
                    + "}]}");
    Map<String, Object> record = new HashMap<>();
    record.put("v", value);
    GenericRecord converted = AvroValues.toRecord(record, schema);
    return converted.get("v");
  }

  private static GenericData.Fixed fixed(String type, byte[] bytes) {
    return new GenericData.Fixed(new Schema.Parser().parse(type), bytes);
  }
}
