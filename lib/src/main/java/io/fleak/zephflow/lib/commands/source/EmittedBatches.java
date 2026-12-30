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
import io.fleak.zephflow.lib.commands.filedecode.UnitRun;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.util.List;
import java.util.Map;

/**
 * Dead-letters, as their JSON, the records of a {@link BatchEmittingConverter}'s batches that the
 * sinks rejected after the batch was handed over. A rejected record a node made from the batch
 * cannot be traced to one of the batch's, so every record of the batch is dead-lettered then, once.
 */
final class EmittedBatches<T> {

  private static final class Emitted<T> {
    final T sourceRecord;
    boolean deadLetteredWhole;

    Emitted(T sourceRecord) {
      this.sourceRecord = sourceRecord;
    }
  }

  // Weak keys compare by identity and hold a batch only while a sink may still reject its records
  private final Map<List<RecordFleakData>, Emitted<T>> emittedByBatch =
      new MapMaker().weakKeys().makeMap();
  private final DlqWriter dlqWriter;
  private final RawDataEncoder<T> encoder;
  private RuntimeException failure;
  private boolean written;

  EmittedBatches(DlqWriter dlqWriter, RawDataEncoder<T> encoder) {
    this.dlqWriter = dlqWriter;
    this.encoder = encoder;
  }

  void add(List<RecordFleakData> batch, T sourceRecord) {
    if (dlqWriter != null) {
      emittedByBatch.put(batch, new Emitted<>(sourceRecord));
    }
  }

  /** A failed DLQ write is kept for {@link #finish}: thrown here it would fail the next batch. */
  void deadLetter(List<RejectedInput> rejections) {
    if (dlqWriter == null || failure != null) {
      return;
    }
    try {
      for (RejectedInput rejection : rejections) {
        Emitted<T> emitted = emittedByBatch.get(rejection.input());
        if (emitted == null || emitted.deadLetteredWhole) {
          continue;
        }
        if (rejection.input().stream().anyMatch(r -> r == rejection.written())) {
          write(emitted.sourceRecord, rejection.written(), rejection);
        } else {
          emitted.deadLetteredWhole = true;
          rejection.input().forEach(r -> write(emitted.sourceRecord, r, rejection));
        }
      }
    } catch (RuntimeException e) {
      failure = e;
    }
  }

  /** Stores {@code rejections} before a commit; throws if any rejection so far was not stored. */
  void finish(List<RejectedInput> rejections) {
    deadLetter(rejections);
    if (failure != null) {
      throw failure;
    }
    if (written) {
      dlqWriter.flush();
      written = false;
    }
  }

  private void write(T sourceRecord, RecordFleakData rejected, RejectedInput rejection) {
    SerializedEvent fetched = encoder.serialize(sourceRecord);
    byte[] json = RecordJsonEncoder.encodeWithin(rejected, UnitRun.MAX_RECORD_ENTRY_BYTES);
    dlqWriter.writeToDlq(
        System.currentTimeMillis(),
        json == null ? fetched : new SerializedEvent(fetched.key(), json, null),
        json == null
            ? rejection.errorMessage() + UnitRun.RECORD_OVER_CAP
            : rejection.errorMessage(),
        rejection.nodeId());
    written = true;
  }
}
