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

import com.google.common.collect.MapMaker;
import io.fleak.zephflow.api.SourceEventAcceptor.RejectedInput;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import java.util.List;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;

/**
 * Source records by the input handed downstream for them, so that a record a sink rejects late is
 * dead-lettered as its source record.
 */
@Slf4j
final class UnconfirmedInputs<T> {

  private static final class Held<T> {
    final T sourceRecord;
    boolean deadLettered;

    Held(T sourceRecord) {
      this.sourceRecord = sourceRecord;
    }
  }

  // Weak keys compare by identity and hold an input only while a sink may still reject its records
  private final Map<List<RecordFleakData>, Held<T>> heldByInput =
      new MapMaker().weakKeys().makeMap();

  void add(List<RecordFleakData> input, T sourceRecord) {
    heldByInput.put(input, new Held<>(sourceRecord));
  }

  /** Stores each source record behind {@code rejections} once; a failed write propagates. */
  void deadLetter(
      List<RejectedInput> rejections, DlqWriter dlqWriter, RawDataEncoder<T> rawDataEncoder) {
    boolean written = false;
    for (RejectedInput rejected : rejections) {
      Held<T> held = heldByInput.get(rejected.input());
      if (held == null) {
        log.warn(
            "Node {} rejected a record of an input that had already failed: {}",
            rejected.nodeId(),
            rejected.errorMessage());
        continue;
      }
      if (held.deadLettered) {
        continue;
      }
      dlqWriter.writeToDlq(
          System.currentTimeMillis(),
          rawDataEncoder.serialize(held.sourceRecord),
          rejected.errorMessage(),
          rejected.nodeId());
      held.deadLettered = true;
      written = true;
    }
    if (written) {
      dlqWriter.flush();
    }
  }
}
