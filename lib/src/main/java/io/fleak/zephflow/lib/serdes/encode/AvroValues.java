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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/**
 * Records to Avro values, following the schema: the inverse of the Avro reader's conversion.
 * Timestamps and times of day are epoch milliseconds and milliseconds since midnight, scaled to the
 * schema's unit, or ISO-8601 text; dates are days since 1970-01-01 or ISO dates; decimals are text
 * or numbers; uuids are text; other bytes and fixed are base64. A missing or null field takes the
 * null branch of its union, else its default. Keys the schema does not name are left out.
 */
final class AvroValues {

  private AvroValues() {}

  /**
   * @throws IllegalArgumentException naming the field when the record does not fit the schema
   */
  static GenericRecord toRecord(Map<String, Object> record, Schema schema) {
    return record(record, schema, "");
  }

  private static GenericRecord record(Map<?, ?> value, Schema schema, String path) {
    GenericRecord record = new GenericData.Record(schema);
    for (Schema.Field field : schema.getFields()) {
      String fieldPath = path.isEmpty() ? field.name() : path + "." + field.name();
      Object fieldValue = value.get(field.name());
      if (fieldValue == null && !allowsNull(field.schema()) && field.hasDefaultValue()) {
        record.put(field.pos(), GenericData.get().getDefaultValue(field));
      } else {
        record.put(field.pos(), convert(fieldValue, field.schema(), fieldPath));
      }
    }
    return record;
  }

  private static Object convert(Object value, Schema schema, String path) {
    if (schema.getType() == Schema.Type.UNION) {
      return union(value, schema, path);
    }
    if (value == null) {
      if (schema.getType() == Schema.Type.NULL) return null;
      throw fail(path, "a value is required");
    }
    try {
      return value(value, schema, path);
    } catch (ArithmeticException e) {
      throw fail(path, "the value is out of range for " + schema.getType().getName());
    }
  }

  private static Object value(Object value, Schema schema, String path) {
    LogicalType logical = schema.getLogicalType();
    return switch (schema.getType()) {
      case NULL -> throw fail(path, "expected null");
      case BOOLEAN -> {
        if (value instanceof Boolean bool) yield bool;
        throw fail(path, "expected a boolean, got " + describe(value));
      }
      case INT ->
          logical instanceof LogicalTypes.Date
              ? Math.toIntExact(days(value, path))
              : logical instanceof LogicalTypes.TimeMillis
                  ? Math.toIntExact(timeOfDayMillis(value, path))
                  : toInt(integral(value, path), path);
      case LONG -> longValue(value, logical, path);
      case FLOAT -> {
        double real = real(value, path);
        float narrowed = (float) real;
        if (Float.isInfinite(narrowed) && !Double.isInfinite(real)) {
          throw fail(path, "out of range for float, got " + value);
        }
        yield narrowed;
      }
      case DOUBLE -> real(value, path);
      case STRING -> {
        if (value instanceof String text) yield text;
        throw fail(path, "expected text, got " + describe(value));
      }
      case ENUM -> {
        if (value instanceof String symbol && schema.hasEnumSymbol(symbol)) {
          yield new GenericData.EnumSymbol(schema, symbol);
        }
        throw fail(path, "expected one of " + schema.getEnumSymbols() + ", got " + describe(value));
      }
      case BYTES -> ByteBuffer.wrap(bytes(value, logical, path));
      case FIXED -> new GenericData.Fixed(schema, fixed(value, schema, path));
      case ARRAY -> {
        if (!(value instanceof List<?> items)) {
          throw fail(path, "expected an array, got " + describe(value));
        }
        List<Object> converted = new ArrayList<>(items.size());
        for (int i = 0; i < items.size(); i++) {
          converted.add(convert(items.get(i), schema.getElementType(), path + "[" + i + "]"));
        }
        yield new GenericData.Array<>(schema, converted);
      }
      case MAP -> {
        if (!(value instanceof Map<?, ?> entries)) {
          throw fail(path, "expected an object, got " + describe(value));
        }
        Map<String, Object> converted = new HashMap<>();
        for (Map.Entry<?, ?> entry : entries.entrySet()) {
          String key = String.valueOf(entry.getKey());
          converted.put(key, convert(entry.getValue(), schema.getValueType(), path + "." + key));
        }
        yield converted;
      }
      case RECORD -> {
        if (value instanceof Map<?, ?> fields) yield record(fields, schema, path);
        throw fail(path, "expected an object, got " + describe(value));
      }
      case UNION -> throw new IllegalStateException("unions are converted above");
    };
  }

  /**
   * The branch of the value's own type, else the first branch it fits; null takes the null branch.
   */
  private static Object union(Object value, Schema schema, String path) {
    if (value == null) {
      if (allowsNull(schema)) return null;
      throw fail(path, "a value is required");
    }
    Schema.Type ownType = ownType(value);
    List<Schema> branches = new ArrayList<>(schema.getTypes());
    branches.sort(Comparator.comparing(branch -> branch.getType() != ownType));
    List<String> reasons = new ArrayList<>();
    for (Schema branch : branches) {
      if (branch.getType() == Schema.Type.NULL) continue;
      try {
        return convert(value, branch, path);
      } catch (IllegalArgumentException e) {
        reasons.add(e.getMessage());
      }
    }
    throw fail(path, "fits no branch of the union: " + String.join("; ", reasons));
  }

  private static Schema.Type ownType(Object value) {
    return switch (value) {
      case Double ignored -> Schema.Type.DOUBLE;
      case Float ignored -> Schema.Type.FLOAT;
      case Long ignored -> Schema.Type.LONG;
      case BigInteger ignored -> Schema.Type.LONG;
      case Integer ignored -> Schema.Type.INT;
      case Short ignored -> Schema.Type.INT;
      case Byte ignored -> Schema.Type.INT;
      case String ignored -> Schema.Type.STRING;
      case Boolean ignored -> Schema.Type.BOOLEAN;
      default -> null;
    };
  }

  private static boolean allowsNull(Schema schema) {
    return switch (schema.getType()) {
      case NULL -> true;
      case UNION -> schema.getTypes().stream().anyMatch(type -> type.getType() == Schema.Type.NULL);
      default -> false;
    };
  }

  private static long longValue(Object value, LogicalType logical, String path) {
    long scale = timeScale(logical);
    if (scale == 0) return integral(value, path);
    if (logical instanceof LogicalTypes.TimeMicros) {
      return value instanceof String text
          ? timeOfDayNanos(text, path) / 1_000L
          : Math.multiplyExact(integral(value, path), scale);
    }
    if (value instanceof String text) {
      Instant instant = instant(text, local(logical), path);
      long nanosPerUnit = 1_000_000L / scale;
      return Math.addExact(
          Math.multiplyExact(instant.getEpochSecond(), 1_000_000_000L / nanosPerUnit),
          instant.getNano() / nanosPerUnit);
    }
    return Math.multiplyExact(integral(value, path), scale);
  }

  /** How many of the schema's units make a millisecond; 0 for a plain long. */
  private static long timeScale(LogicalType logical) {
    return switch (logical) {
      case LogicalTypes.TimestampMillis ignored -> 1;
      case LogicalTypes.LocalTimestampMillis ignored -> 1;
      case LogicalTypes.TimestampMicros ignored -> 1_000;
      case LogicalTypes.LocalTimestampMicros ignored -> 1_000;
      case LogicalTypes.TimeMicros ignored -> 1_000;
      case LogicalTypes.TimestampNanos ignored -> 1_000_000;
      case LogicalTypes.LocalTimestampNanos ignored -> 1_000_000;
      case null, default -> 0;
    };
  }

  private static boolean local(LogicalType logical) {
    return logical instanceof LogicalTypes.LocalTimestampMillis
        || logical instanceof LogicalTypes.LocalTimestampMicros
        || logical instanceof LogicalTypes.LocalTimestampNanos;
  }

  /** ISO-8601 with an offset; a local timestamp also takes text without one, read as UTC. */
  private static Instant instant(String text, boolean local, String path) {
    try {
      return Instant.parse(text);
    } catch (DateTimeParseException e) {
      if (local) {
        try {
          return LocalDateTime.parse(text).toInstant(ZoneOffset.UTC);
        } catch (DateTimeParseException ignored) {
          // reported below
        }
      }
      throw fail(path, "expected epoch milliseconds or an ISO-8601 timestamp, got " + quote(text));
    }
  }

  private static long days(Object value, String path) {
    if (value instanceof String text) {
      try {
        return LocalDate.parse(text).toEpochDay();
      } catch (DateTimeParseException e) {
        throw fail(path, "expected days since 1970-01-01 or an ISO date, got " + quote(text));
      }
    }
    return integral(value, path);
  }

  private static long timeOfDayMillis(Object value, String path) {
    if (value instanceof String text) return timeOfDayNanos(text, path) / 1_000_000L;
    return integral(value, path);
  }

  private static long timeOfDayNanos(String text, String path) {
    try {
      return LocalTime.parse(text).toNanoOfDay();
    } catch (DateTimeParseException e) {
      throw fail(path, "expected milliseconds since midnight or an ISO time, got " + quote(text));
    }
  }

  private static long integral(Object value, String path) {
    try {
      return switch (value) {
        case Long l -> l;
        case Integer i -> i;
        case Short s -> s;
        case Byte b -> b;
        case BigInteger big -> big.longValueExact();
        case Number number -> new BigDecimal(number.toString()).longValueExact();
        default -> throw fail(path, "expected a whole number, got " + describe(value));
      };
    } catch (ArithmeticException e) {
      throw fail(path, "expected a whole number in range, got " + value);
    }
  }

  private static int toInt(long value, String path) {
    if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
      throw fail(path, "expected a whole number in int range, got " + value);
    }
    return (int) value;
  }

  /** The reader turns non-finite numbers into text, so text takes them back. */
  private static double real(Object value, String path) {
    if (value instanceof Number number) return number.doubleValue();
    if (value instanceof String text) {
      switch (text) {
        case "NaN" -> {
          return Double.NaN;
        }
        case "Infinity" -> {
          return Double.POSITIVE_INFINITY;
        }
        case "-Infinity" -> {
          return Double.NEGATIVE_INFINITY;
        }
        default -> {}
      }
    }
    throw fail(path, "expected a number, got " + describe(value));
  }

  private static byte[] bytes(Object value, LogicalType logical, String path) {
    if (logical instanceof LogicalTypes.Decimal decimal) {
      return unscaled(value, decimal, path).toByteArray();
    }
    return base64(value, path);
  }

  private static byte[] fixed(Object value, Schema schema, String path) {
    int size = schema.getFixedSize();
    LogicalType logical = schema.getLogicalType();
    if (logical != null && "uuid".equals(logical.getName()) && size == 16) {
      if (!(value instanceof String text)) {
        throw fail(path, "expected a uuid, got " + describe(value));
      }
      UUID uuid;
      try {
        uuid = UUID.fromString(text);
      } catch (IllegalArgumentException e) {
        throw fail(path, "expected a uuid, got " + quote(text));
      }
      return ByteBuffer.allocate(16)
          .putLong(uuid.getMostSignificantBits())
          .putLong(uuid.getLeastSignificantBits())
          .array();
    }
    byte[] bytes;
    if (logical instanceof LogicalTypes.Decimal decimal) {
      byte[] unscaled = unscaled(value, decimal, path).toByteArray();
      if (unscaled.length > size) throw fail(path, "the decimal does not fit " + size + " bytes");
      bytes = new byte[size];
      byte sign = (byte) (unscaled[0] < 0 ? -1 : 0);
      Arrays.fill(bytes, 0, size - unscaled.length, sign);
      System.arraycopy(unscaled, 0, bytes, size - unscaled.length, unscaled.length);
      return bytes;
    }
    bytes = base64(value, path);
    if (bytes.length != size) {
      throw fail(path, "expected " + size + " bytes, got " + bytes.length);
    }
    return bytes;
  }

  private static BigInteger unscaled(Object value, LogicalTypes.Decimal decimal, String path) {
    BigDecimal number;
    try {
      number =
          switch (value) {
            case String text -> new BigDecimal(text);
            case Number n -> new BigDecimal(n.toString());
            default -> throw fail(path, "expected a decimal number, got " + describe(value));
          };
      number = number.setScale(decimal.getScale());
    } catch (NumberFormatException e) {
      throw fail(path, "expected a decimal number, got " + quote(String.valueOf(value)));
    } catch (ArithmeticException e) {
      throw fail(path, "expected at most " + decimal.getScale() + " decimal places, got " + value);
    }
    if (number.precision() > decimal.getPrecision()) {
      throw fail(path, "expected at most " + decimal.getPrecision() + " digits, got " + value);
    }
    return number.unscaledValue();
  }

  private static byte[] base64(Object value, String path) {
    if (value instanceof String text) {
      try {
        return Base64.getDecoder().decode(text);
      } catch (IllegalArgumentException e) {
        throw fail(path, "expected base64 text");
      }
    }
    throw fail(path, "expected base64 text, got " + describe(value));
  }

  private static String describe(Object value) {
    return switch (value) {
      case String text -> "text " + quote(text);
      case Boolean bool -> "boolean " + bool;
      case Number number -> "number " + number;
      case List<?> ignored -> "an array";
      case Map<?, ?> ignored -> "an object";
      default -> value.getClass().getSimpleName();
    };
  }

  private static String quote(String text) {
    return "'" + (text.length() > 40 ? text.substring(0, 40) + "…" : text) + "'";
  }

  private static IllegalArgumentException fail(String path, String reason) {
    return new IllegalArgumentException("field " + path + ": " + reason);
  }
}
