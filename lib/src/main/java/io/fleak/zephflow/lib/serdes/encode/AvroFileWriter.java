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

import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.BlobFileWriter;
import java.io.File;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import org.apache.avro.Schema;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;

/** Writes each batch as one Avro object container file, its blocks compressed with deflate. */
final class AvroFileWriter implements BlobFileWriter<RecordFleakData> {

  private final Schema schema;

  AvroFileWriter(Schema schema) {
    this.schema = schema;
  }

  @Override
  public List<File> writeToTempFiles(List<RecordFleakData> records, Path tempDir) throws Exception {
    File file = tempDir.resolve(UUID.randomUUID() + "." + getFileExtension()).toFile();
    try (DataFileWriter<GenericRecord> writer =
        new DataFileWriter<>(new GenericDatumWriter<GenericRecord>(schema))) {
      writer.setCodec(CodecFactory.deflateCodec(CodecFactory.DEFAULT_DEFLATE_LEVEL));
      writer.create(schema, file);
      for (RecordFleakData record : records) {
        writer.append(AvroValues.toRecord(record.unwrap(), schema));
      }
    }
    return List.of(file);
  }

  @Override
  public String getFileExtension() {
    return "avro";
  }

  @Override
  public void validateRecord(RecordFleakData record) {
    if (record == null) {
      throw new IllegalArgumentException("Record cannot be null");
    }
    AvroValues.toRecord(record.unwrap(), schema);
  }
}
