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

import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import io.fleak.zephflow.lib.utils.JsonUtils;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;

public final class RecordJsonEncoder implements RawDataEncoder<RecordFleakData> {

  private final int maxBytes;

  public RecordJsonEncoder(int maxBytes) {
    this.maxBytes = maxBytes;
  }

  @Override
  public SerializedEvent serialize(RecordFleakData record) {
    byte[] json = encodeWithin(record, maxBytes);
    if (json == null) {
      throw new IllegalArgumentException("the record's JSON is over " + maxBytes + " bytes");
    }
    return new SerializedEvent(null, json, null);
  }

  public static byte[] encodeWithin(RecordFleakData record, int maxBytes) {
    CappedOutputStream out = new CappedOutputStream(maxBytes);
    try {
      JsonUtils.OBJECT_MAPPER.writeValue(out, record);
    } catch (IOException e) {
      if (out.overCap) {
        return null;
      }
      throw new UncheckedIOException(e);
    }
    return out.bytes.toByteArray();
  }

  private static final class CappedOutputStream extends OutputStream {
    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    private final int maxBytes;
    private boolean overCap;

    CappedOutputStream(int maxBytes) {
      this.maxBytes = maxBytes;
    }

    @Override
    public void write(int b) throws IOException {
      ensureRoom(1);
      bytes.write(b);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      ensureRoom(len);
      bytes.write(b, off, len);
    }

    private void ensureRoom(int len) throws IOException {
      if (overCap || bytes.size() + (long) len > maxBytes) {
        overCap = true;
        throw new IOException("over " + maxBytes + " bytes");
      }
    }
  }
}
