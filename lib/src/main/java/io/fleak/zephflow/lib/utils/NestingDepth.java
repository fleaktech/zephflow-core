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
package io.fleak.zephflow.lib.utils;

import io.fleak.zephflow.api.structure.ArrayFleakData;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;

/**
 * How deeply a record may nest. Many walks over {@link FleakData} recurse once per level, so a
 * deeper record could overflow the stack and end the process; such a record fails on its own.
 */
public final class NestingDepth {

  /** The most records and arrays a record may nest, counting itself. */
  public static final int MAX = 128;

  private NestingDepth() {}

  /** The failure of a record that nests deeper than {@link #MAX} levels. */
  public static final class RecordTooDeepException extends IllegalArgumentException {
    public RecordTooDeepException() {
      super("record nests deeper than " + MAX + " levels");
    }
  }

  /**
   * Whether {@code data} nests more than {@link #MAX} records and arrays, without recursing. Only
   * records and arrays are walked, so a value of another kind or null is never too deep.
   */
  public static boolean exceedsMax(FleakData data) {
    if (children(data) == null) {
      return false;
    }
    ArrayList<FleakData> pending = new ArrayList<>();
    int[] depths = new int[16];
    pending.add(data);
    depths[0] = 1;
    while (!pending.isEmpty()) {
      int top = pending.size() - 1;
      FleakData node = pending.remove(top);
      int depth = depths[top];
      if (depth > MAX) {
        return true;
      }
      for (FleakData child : children(node)) {
        if (children(child) != null) {
          if (pending.size() == depths.length) {
            depths = Arrays.copyOf(depths, depths.length * 2);
          }
          depths[pending.size()] = depth + 1;
          pending.add(child);
        }
      }
    }
    return false;
  }

  private static Collection<FleakData> children(FleakData data) {
    if (data instanceof RecordFleakData record) {
      return record.getPayload().values();
    }
    if (data instanceof ArrayFleakData array) {
      return array.getArrayPayload();
    }
    return null;
  }
}
