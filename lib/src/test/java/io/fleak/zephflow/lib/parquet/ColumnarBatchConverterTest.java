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
package io.fleak.zephflow.lib.parquet;

import static org.junit.jupiter.api.Assertions.*;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.types.*;
import java.util.*;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class ColumnarBatchConverterTest {

  private static final String ISO_TIMESTAMP = "2026-06-20T15:03:51Z";
  private static final long ISO_TIMESTAMP_MICROS = 1_781_967_831_000_000L;

  @Test
  void partitionColumnProjectionPreservesOriginalAndRemainingColumnOrder() {
    StructType schema =
        new StructType()
            .add("id", IntegerType.INTEGER, false)
            .add("partition", StringType.STRING, false)
            .add("value", DoubleType.DOUBLE, true);
    var original =
        ColumnarBatchConverter.convertSingleBatch(
                List.of(Map.of("id", 7, "partition", "west", "value", 2.5)), schema)
            .getData();
    var projected = original.withDeletedColumnAt(1);
    assertEquals(
        List.of("id", "value"),
        projected.getSchema().fields().stream().map(StructField::getName).toList());
    assertEquals(1, projected.getSize());
    assertEquals(7, projected.getColumnVector(0).getInt(0));
    assertEquals(2.5, projected.getColumnVector(1).getDouble(0));
    assertSame(original.getColumnVector(2), projected.getColumnVector(1));
    assertEquals(schema, original.getSchema());
    assertEquals("west", original.getColumnVector(1).getString(0));
    var valueOnly = projected.withDeletedColumnAt(0);
    assertEquals("value", valueOnly.getSchema().at(0).getName());
    assertEquals(2, projected.getSchema().fields().size());
    assertThrows(IndexOutOfBoundsException.class, () -> original.withDeletedColumnAt(-1));
    assertThrows(IndexOutOfBoundsException.class, () -> original.withDeletedColumnAt(3));
  }

  @Test
  void testIntegerParseFailure() {
    StructType schema = new StructType(List.of(new StructField("age", IntegerType.INTEGER, false)));

    List<Map<String, Object>> data = List.of(Map.of("age", "invalid"));

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> ColumnarBatchConverter.convertToColumnarBatch(data, schema));

    assertEquals(
        "Cannot convert value 'invalid' to integer for field 'age'", exception.getMessage());
  }

  @Test
  void testLongParseFailure() {
    StructType schema = new StructType(List.of(new StructField("id", LongType.LONG, false)));

    List<Map<String, Object>> data = List.of(Map.of("id", "not_a_number"));

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> ColumnarBatchConverter.convertToColumnarBatch(data, schema));

    assertEquals(
        "Cannot convert value 'not_a_number' to long for field 'id'", exception.getMessage());
  }

  @Test
  void testDoubleParseFailure() {
    StructType schema = new StructType(List.of(new StructField("price", DoubleType.DOUBLE, false)));

    List<Map<String, Object>> data = List.of(Map.of("price", "abc"));

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> ColumnarBatchConverter.convertToColumnarBatch(data, schema));

    assertEquals("Cannot convert value 'abc' to double for field 'price'", exception.getMessage());
  }

  @Test
  void testTimestampParseFailure() {
    StructType schema =
        new StructType(List.of(new StructField("created_at", TimestampType.TIMESTAMP, false)));

    List<Map<String, Object>> data = List.of(Map.of("created_at", "invalid_timestamp"));

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> ColumnarBatchConverter.convertToColumnarBatch(data, schema));

    assertEquals(
        "Cannot convert value 'invalid_timestamp' to timestamp for field 'created_at'",
        exception.getMessage());
  }

  @Test
  void testArrayTypeMismatch() {
    StructType schema =
        new StructType(
            List.of(new StructField("tags", new ArrayType(StringType.STRING, true), false)));

    List<Map<String, Object>> data = List.of(Map.of("tags", "not_an_array"));

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> ColumnarBatchConverter.convertToColumnarBatch(data, schema));

    assertEquals("Expected array for field 'tags' but got String", exception.getMessage());
  }

  @Test
  void testStructTypeMismatch() {
    StructType innerStruct =
        new StructType(List.of(new StructField("city", StringType.STRING, true)));
    StructType schema = new StructType(List.of(new StructField("address", innerStruct, false)));

    List<Map<String, Object>> data = List.of(Map.of("address", "not_a_map"));

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> ColumnarBatchConverter.convertToColumnarBatch(data, schema));

    assertEquals("Expected map/struct for field 'address' but got String", exception.getMessage());
  }

  @Test
  void testSimpleColumnVectorValidationFailure() {
    StructType schema =
        new StructType(List.of(new StructField("count", IntegerType.INTEGER, false)));

    List<Map<String, Object>> data = List.of(Map.of("count", "not_an_integer"));

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> ColumnarBatchConverter.convertToColumnarBatch(data, schema));

    assertEquals(
        "Cannot convert value 'not_an_integer' to integer for field 'count'",
        exception.getMessage());
  }

  @Test
  void testSuccessfulConversion() {
    StructType schema =
        new StructType(
            List.of(
                new StructField("name", StringType.STRING, false),
                new StructField("age", IntegerType.INTEGER, false)));

    List<Map<String, Object>> data =
        List.of(Map.of("name", "Alice", "age", 30), Map.of("name", "Bob", "age", 25));

    assertDoesNotThrow(
        () -> {
          var batch = ColumnarBatchConverter.convertToColumnarBatch(data, schema);
          assertTrue(batch.hasNext());
          var filteredBatch = batch.next();
          assertEquals(2, filteredBatch.getData().getSize());
        });
  }

  @Test
  void isoTimestampStringWritesAsMicrosAtTopLevel() {
    assertEquals(ISO_TIMESTAMP_MICROS, column(TimestampType.TIMESTAMP, ISO_TIMESTAMP).getLong(0));
    assertEquals(
        ISO_TIMESTAMP_MICROS, column(TimestampNTZType.TIMESTAMP_NTZ, ISO_TIMESTAMP).getLong(0));
  }

  @Test
  void isoTimestampStringKeepsOffsetAndMicroseconds() {
    assertEquals(
        ISO_TIMESTAMP_MICROS + 123_456L,
        column(TimestampType.TIMESTAMP, "2026-06-20T17:03:51.123456+02:00").getLong(0));
  }

  @Test
  void isoTimestampStringWritesInNestedStructArrayAndMap() {
    StructType nested =
        new StructType()
            .add(
                "ApplicationArea",
                new StructType()
                    .add("CreationDateTime", TimestampType.TIMESTAMP, true)
                    .add("History", new ArrayType(TimestampType.TIMESTAMP, true), true),
                true);
    ColumnVector applicationArea =
        column(
                nested,
                Map.of(
                    "ApplicationArea",
                    Map.of("CreationDateTime", ISO_TIMESTAMP, "History", List.of(ISO_TIMESTAMP))))
            .getChild(0);

    assertEquals(ISO_TIMESTAMP_MICROS, applicationArea.getChild(0).getLong(0));
    assertEquals(ISO_TIMESTAMP_MICROS, applicationArea.getChild(1).getChild(0).getLong(0));
    assertEquals(
        ISO_TIMESTAMP_MICROS,
        column(new ArrayType(TimestampType.TIMESTAMP, true), List.of(ISO_TIMESTAMP))
            .getChild(0)
            .getLong(0));
    assertEquals(
        ISO_TIMESTAMP_MICROS,
        column(
                new MapType(StringType.STRING, TimestampType.TIMESTAMP, true),
                Map.of("key", ISO_TIMESTAMP))
            .getMap(0)
            .getValues()
            .getLong(0));
  }

  @ParameterizedTest
  @MethodSource("epochMillisTimestamps")
  void epochMillisTimestampWritesTheSameInstantAtEveryNestingLevel(
      DataType timestampType, Object epochMillis) {
    StructType nested =
        new StructType()
            .add("at", timestampType, true)
            .add("history", new ArrayType(timestampType, true), true);
    Map<String, Object> struct = Map.of("at", epochMillis, "history", List.of(epochMillis));
    ColumnVector structVector = column(nested, struct);
    ColumnVector structInArray = column(new ArrayType(nested, true), List.of(struct)).getChild(0);
    ColumnVector structInMap =
        column(new MapType(StringType.STRING, nested, true), Map.of("key", struct))
            .getMap(0)
            .getValues();

    assertEquals(ISO_TIMESTAMP_MICROS, column(timestampType, epochMillis).getLong(0));
    for (ColumnVector structColumn : List.of(structVector, structInArray, structInMap)) {
      assertEquals(ISO_TIMESTAMP_MICROS, structColumn.getChild(0).getLong(0));
      assertEquals(ISO_TIMESTAMP_MICROS, structColumn.getChild(1).getChild(0).getLong(0));
    }
  }

  private static Stream<Arguments> epochMillisTimestamps() {
    return Stream.of(TimestampType.TIMESTAMP, TimestampNTZType.TIMESTAMP_NTZ)
        .flatMap(
            type ->
                Stream.of(
                    Arguments.of(type, 1_781_967_831_000L), Arguments.of(type, "1781967831000")));
  }

  @Test
  void integerTimestampReadsAsEpochMillisWhenNested() {
    StructType nested = new StructType().add("at", TimestampType.TIMESTAMP, true);
    assertEquals(1_000L, column(TimestampType.TIMESTAMP, 1).getLong(0));
    assertEquals(1_000L, column(nested, Map.of("at", 1)).getChild(0).getLong(0));
  }

  @Test
  void nonIntegralTimestampNumberIsRejectedWhenNested() {
    StructType nested = new StructType().add("at", TimestampType.TIMESTAMP, true);
    assertThrows(
        InvalidRecordException.class, () -> column(TimestampType.TIMESTAMP, 1_781_967_831_000.0));
    assertThrows(
        InvalidRecordException.class,
        () -> column(nested, Map.of("at", 1_781_967_831_000.0)).getChild(0).getLong(0));
  }

  @Test
  void nestedEpochMillisOutsideTheMicrosRangeIsRejected() {
    StructType nested = new StructType().add("at", TimestampType.TIMESTAMP, true);
    for (Object nanoseconds : List.of(1_750_000_000_000_000_000L, "1750000000000000000")) {
      assertThrows(
          InvalidRecordException.class,
          () -> column(nested, Map.of("at", nanoseconds)).getChild(0).getLong(0));
    }
  }

  @Test
  void topLevelEpochMillisOutsideTheMicrosRangeIsRejectedNamingFieldAndValue() {
    for (Object nanoseconds : List.of(1_750_000_000_000_000_000L, "1750000000000000000")) {
      InvalidRecordException scalar =
          assertThrows(
              InvalidRecordException.class, () -> column(TimestampType.TIMESTAMP, nanoseconds));
      assertEquals(
          "Cannot convert value '1750000000000000000' to timestamp for field 'value'",
          scalar.getMessage());
      InvalidRecordException element =
          assertThrows(
              InvalidRecordException.class,
              () -> column(new ArrayType(TimestampType.TIMESTAMP, true), List.of(nanoseconds)));
      assertEquals(
          "Cannot convert value '1750000000000000000' to timestamp for field 'value[element]'",
          element.getMessage());
    }
  }

  @Test
  void timestampStringsWithoutZoneOrInvalidAreRejected() {
    StructType nested = new StructType().add("at", TimestampType.TIMESTAMP, true);
    for (String text :
        List.of("2026-06-20T15:03:51", "invalid_timestamp", "+300000-01-01T00:00:00Z")) {
      assertThrows(InvalidRecordException.class, () -> column(TimestampType.TIMESTAMP, text));
      assertThrows(
          InvalidRecordException.class,
          () -> column(nested, Map.of("at", text)).getChild(0).getLong(0));
    }
  }

  private static ColumnVector column(DataType type, Object value) {
    Map<String, Object> record = new HashMap<>();
    record.put("value", value);
    return ColumnarBatchConverter.convertSingleBatch(
            List.of(record), new StructType().add("value", type, true))
        .getData()
        .getColumnVector(0);
  }

  @Test
  void mapVectorsPreservePairsTypesNullsAndInput() {
    Map<String, Object> input = new LinkedHashMap<>();
    input.put("z", "42");
    input.put("a", null);
    input.put("m", 9);
    Map<String, Object> original = new LinkedHashMap<>(input);
    MapValue map = column(new MapType(StringType.STRING, LongType.LONG, true), input).getMap(0);
    assertEquals(3, map.getSize());
    assertEquals(StringType.STRING, map.getKeys().getDataType());
    assertEquals(LongType.LONG, map.getValues().getDataType());
    assertEquals(3, map.getKeys().getSize());
    assertEquals(3, map.getValues().getSize());
    assertEquals("z", map.getKeys().getString(0));
    assertEquals(42L, map.getValues().getLong(0));
    assertEquals("a", map.getKeys().getString(1));
    assertTrue(map.getValues().isNullAt(1));
    assertEquals("m", map.getKeys().getString(2));
    assertEquals(9L, map.getValues().getLong(2));
    assertEquals(original, input);
    assertEquals("42", input.get("z"));
  }

  @Test
  void emptyAndNullMapsHaveCorrectVectors() {
    MapType type = new MapType(StringType.STRING, StringType.STRING, true);
    MapValue empty = column(type, Map.of()).getMap(0);
    assertEquals(0, empty.getSize());
    assertEquals(0, empty.getKeys().getSize());
    assertEquals(0, empty.getValues().getSize());
    ColumnVector absent = column(type, null);
    assertTrue(absent.isNullAt(0));
    assertNull(absent.getMap(0));
  }

  @Test
  void invalidMapKeysValuesAndShapeAreMarked() {
    MapType type = new MapType(StringType.STRING, LongType.LONG, false);
    Map<Object, Object> nullKey = new HashMap<>();
    nullKey.put(null, 1L);
    Map<String, Object> nullValue = new HashMap<>();
    nullValue.put("a", null);
    for (Object invalid : List.of(nullKey, Map.of(1, 2L), nullValue, Map.of("bad", "NaN"))) {
      assertThrows(InvalidRecordException.class, () -> column(type, invalid).getMap(0));
    }
    assertThrows(InvalidRecordException.class, () -> column(type, List.of("bad")));
  }

  @Test
  void mapKeysAreNotStringifiedOrDeduplicated() {
    Map<Object, Object> input = new LinkedHashMap<>();
    input.put("1", "string key");
    input.put(1, "numeric key");
    assertThrows(
        InvalidRecordException.class,
        () -> column(new MapType(StringType.STRING, StringType.STRING, true), input).getMap(0));
    assertEquals(2, input.size());
  }

  @Test
  void lazyNestedRepresentationFailuresAreMarkedWithoutChangingValidCoercions() {
    StructType inner = new StructType().add("count", LongType.LONG, true);
    ColumnVector valid = column(inner, Map.of("count", 12));
    assertEquals(12L, valid.getChild(0).getLong(0));
    ColumnVector invalid = column(inner, Map.of("count", "not-a-number"));
    assertThrows(InvalidRecordException.class, () -> invalid.getChild(0));
    ColumnVector parentNull = column(inner, null);
    assertTrue(parentNull.getChild(0).isNullAt(0));
    assertEquals(12L, column(LongType.LONG, "12").getLong(0));
    assertEquals((byte) 1, column(ByteType.BYTE, 257).getByte(0));
    assertFalse(column(BooleanType.BOOLEAN, "anything").getBoolean(0));
    assertEquals("12", column(StringType.STRING, 12).getString(0));
  }

  static Stream<Arguments> invalidScalars() {
    return Stream.of(
            ByteType.BYTE,
            ShortType.SHORT,
            IntegerType.INTEGER,
            LongType.LONG,
            FloatType.FLOAT,
            DoubleType.DOUBLE,
            DateType.DATE,
            TimestampType.TIMESTAMP,
            TimestampNTZType.TIMESTAMP_NTZ,
            new DecimalType(20, 2))
        .map(type -> Arguments.of(type, "invalid"));
  }

  @ParameterizedTest
  @MethodSource("invalidScalars")
  void scalarParsingFailuresAreMarked(DataType type, Object value) {
    assertThrows(InvalidRecordException.class, () -> column(type, value));
    assertThrows(
        InvalidRecordException.class,
        () -> column(new MapType(StringType.STRING, type, true), Map.of("bad", value)).getMap(0));
  }

  @Test
  void schemaGetterAndOrdinalFailuresAreNotDataErrors() {
    ColumnVector vector =
        column(new MapType(StringType.STRING, LongType.LONG, true), Map.of("a", 1));
    assertThrows(UnsupportedOperationException.class, () -> vector.getArray(0));
    assertThrows(IndexOutOfBoundsException.class, () -> vector.getMap(1));
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            column(new MapType(IntegerType.INTEGER, LongType.LONG, true), Map.of(1, 2)).getMap(0));
    ColumnVector struct = column(new StructType().add("id", LongType.LONG, true), Map.of("id", 1L));
    RuntimeException ordinal = assertThrows(RuntimeException.class, () -> struct.getChild(9));
    assertFalse(ordinal instanceof InvalidRecordException);
    assertThrows(
        IllegalArgumentException.class, () -> ColumnarBatchConverter.inferSchema(List.of()));
  }

  @Test
  void requiredFieldsAndLazyBinaryBooleanArrayFailuresAreMarked() {
    StructType required = new StructType().add("required", StringType.STRING, false);
    assertThrows(
        InvalidRecordException.class,
        () -> ColumnarBatchConverter.convertSingleBatch(List.of(Map.of()), required));
    for (DataType type :
        List.of(BinaryType.BINARY, BooleanType.BOOLEAN, new ArrayType(LongType.LONG, true))) {
      StructType struct = new StructType().add("nested", type, true);
      ColumnVector invalid = column(struct, Map.of("nested", "invalid"));
      assertThrows(
          InvalidRecordException.class,
          () -> {
            ColumnVector child = invalid.getChild(0);
            if (type instanceof ArrayType) child.getArray(0);
          });
    }
    StructType nullable =
        new StructType()
            .add("binary", BinaryType.BINARY, true)
            .add("bool", BooleanType.BOOLEAN, true);
    ColumnVector valid = column(nullable, Map.of("binary", new byte[] {1, 2}, "bool", true));
    assertArrayEquals(new byte[] {1, 2}, valid.getChild(0).getBinary(0));
    assertTrue(valid.getChild(1).getBoolean(0));
  }
}
