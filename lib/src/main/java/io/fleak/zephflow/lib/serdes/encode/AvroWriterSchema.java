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

import static io.fleak.zephflow.api.ConfigurationPath.of;
import static io.fleak.zephflow.api.ConfigurationValidationException.at;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.avro.Schema;

/** Reads the record schema an Avro writer writes with. */
final class AvroWriterSchema {

  private AvroWriterSchema() {}

  static Schema parse(String sink, JsonNode schema) {
    if (schema == null || schema.isNull()) {
      throw at(
          of("format", "schema"),
          new IllegalArgumentException(sink + ": avro option schema is required when writing"),
          "An Avro record schema is required when writing Avro.");
    }
    if (!schema.isObject() && !(schema.isTextual() && schema.asText().strip().startsWith("{"))) {
      throw at(
          of("format", "schema"),
          new IllegalArgumentException(
              sink
                  + ": avro option schema must be an avro record schema, as a JSON object or a"
                  + " string holding one"),
          "Expected an Avro record schema as a JSON object or a string containing one.");
    }
    Schema parsed;
    try {
      parsed = new Schema.Parser().parse(schema.isTextual() ? schema.asText() : schema.toString());
    } catch (RuntimeException e) {
      // Avro checks field defaults with AvroTypeException, not SchemaParseException.
      throw invalid(sink, e.getMessage(), e);
    }
    if (parsed.getType() != Schema.Type.RECORD) {
      throw invalid(
          sink, "the top-level type is " + parsed.getType().getName() + ", not record", null);
    }
    return parsed;
  }

  private static IllegalArgumentException invalid(String sink, String reason, Exception cause) {
    return at(
        of("format", "schema"),
        new IllegalArgumentException(
            sink + ": avro option schema is not a valid avro record schema: " + reason, cause),
        "Avro schema must be a valid Avro record schema.");
  }
}
