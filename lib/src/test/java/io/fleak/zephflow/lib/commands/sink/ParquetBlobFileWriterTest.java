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
package io.fleak.zephflow.lib.commands.sink;

import static org.junit.jupiter.api.Assertions.*;

import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.parquet.ParquetTestReader;
import java.io.File;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.parquet.example.data.Group;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ParquetBlobFileWriterTest {

  @TempDir Path tempDir;

  private static final Map<String, Object> TEST_AVRO_SCHEMA =
      Map.of(
          "type", "record",
          "name", "TestRecord",
          "fields",
              List.of(
                  Map.of("name", "id", "type", "int"),
                  Map.of("name", "name", "type", "string"),
                  Map.of("name", "value", "type", "double")));

  private ParquetBlobFileWriter writer;

  @BeforeEach
  void setUp() {
    writer = new ParquetBlobFileWriter(TEST_AVRO_SCHEMA);
  }

  @Test
  void testGetFileExtension() {
    assertEquals("parquet", writer.getFileExtension());
  }

  @Test
  void testValidateRecord_nullRecord() {
    assertThrows(IllegalArgumentException.class, () -> writer.validateRecord(null));
  }

  @Test
  void testValidateRecord_validRecord() {
    Map<String, Object> data = Map.of("id", 1, "name", "test", "value", 42.0);
    RecordFleakData record = (RecordFleakData) FleakData.wrap(data);
    assertDoesNotThrow(() -> writer.validateRecord(record));
  }

  @Test
  void testWriteToTempFiles() throws Exception {
    Map<String, Object> data1 = new HashMap<>();
    data1.put("id", 1);
    data1.put("name", "test1");
    data1.put("value", 10.5);

    Map<String, Object> data2 = new HashMap<>();
    data2.put("id", 2);
    data2.put("name", "test2");
    data2.put("value", 20.5);

    RecordFleakData record1 = (RecordFleakData) FleakData.wrap(data1);
    RecordFleakData record2 = (RecordFleakData) FleakData.wrap(data2);

    List<File> parquetFiles = writer.writeToTempFiles(List.of(record1, record2), tempDir);

    assertFalse(parquetFiles.isEmpty());
    for (File parquetFile : parquetFiles) {
      assertTrue(parquetFile.exists());
      assertTrue(parquetFile.getName().endsWith(".parquet"));
      assertTrue(parquetFile.length() > 0);
    }
  }

  @Test
  void testWriteToTempFiles_singleRecord() throws Exception {
    Map<String, Object> data = new HashMap<>();
    data.put("id", 1);
    data.put("name", "single");
    data.put("value", 42.0);

    RecordFleakData record = (RecordFleakData) FleakData.wrap(data);

    List<File> parquetFiles = writer.writeToTempFiles(List.of(record), tempDir);

    assertFalse(parquetFiles.isEmpty());
    for (File parquetFile : parquetFiles) {
      assertTrue(parquetFile.exists());
      assertTrue(parquetFile.length() > 0);
    }
  }

  @Test
  void mapValuesRoundTripThroughSharedParquetWriter() throws Exception {
    Map<String, Object> schema =
        Map.of(
            "type",
            "record",
            "name",
            "MapRecord",
            "fields",
            List.of(
                Map.of("name", "id", "type", "int"),
                Map.of(
                    "name",
                    "attributes",
                    "type",
                    List.of("null", Map.of("type", "map", "values", List.of("null", "string"))))));
    ParquetBlobFileWriter mapWriter = new ParquetBlobFileWriter(schema);
    List<RecordFleakData> records =
        List.of(
            (RecordFleakData) FleakData.wrap(Map.of("id", 1, "attributes", Map.of("region", "eu"))),
            (RecordFleakData) FleakData.wrap(Map.of("id", 2, "attributes", Map.of())),
            (RecordFleakData) FleakData.wrap(Map.of("id", 3)));
    List<File> files = mapWriter.writeToTempFiles(records, tempDir);
    assertEquals(1, files.size());
    {
      var reader = ParquetTestReader.rows(files.getFirst());
      Group first = reader.read();
      assertEquals(1, first.getInteger("id", 0));
      Group entry = first.getGroup("attributes", 0).getGroup("key_value", 0);
      assertEquals("region", entry.getString("key", 0));
      assertEquals("eu", entry.getString("value", 0));
      Group second = reader.read();
      assertEquals(2, second.getInteger("id", 0));
      assertEquals(0, second.getGroup("attributes", 0).getFieldRepetitionCount("key_value"));
      Group third = reader.read();
      assertEquals(3, third.getInteger("id", 0));
      assertEquals(0, third.getFieldRepetitionCount("attributes"));
      assertNull(reader.read());
    }
  }

  @Test
  void epochMillisInNestedTimestampWritesTheSameInstantAsAtTopLevel() throws Exception {
    Map<String, Object> timestampMicros = Map.of("type", "long", "logicalType", "timestamp-micros");
    Map<String, Object> schema =
        Map.of(
            "type",
            "record",
            "name",
            "Event",
            "fields",
            List.of(
                Map.of("name", "created", "type", timestampMicros),
                Map.of(
                    "name",
                    "app",
                    "type",
                    Map.of(
                        "type",
                        "record",
                        "name",
                        "App",
                        "fields",
                        List.of(Map.of("name", "CreationDateTime", "type", timestampMicros))))));
    RecordFleakData record =
        (RecordFleakData)
            FleakData.wrap(
                Map.of(
                    "created",
                    1_781_967_831_000L,
                    "app",
                    Map.of("CreationDateTime", 1_781_967_831_000L)));

    List<File> files = new ParquetBlobFileWriter(schema).writeToTempFiles(List.of(record), tempDir);

    Group row = ParquetTestReader.rows(files.getFirst()).read();
    assertEquals(1_781_967_831_000_000L, row.getLong("created", 0));
    assertEquals(1_781_967_831_000_000L, row.getGroup("app", 0).getLong("CreationDateTime", 0));
  }
}
