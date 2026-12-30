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
package io.fleak.zephflow.lib.commands.fssource;

import static io.fleak.zephflow.lib.utils.MiscUtils.METADATA_FS_SOURCE_URN;

import com.google.common.collect.MapMaker;
import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.SourceEventAcceptor.RejectedInput;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.filedecode.UnitRun;
import io.fleak.zephflow.lib.commands.fssource.util.PendingFile;
import io.fleak.zephflow.lib.commands.source.RecordJsonEncoder;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

/**
 * The files read by a run whose nodes can hold records. Dead-letters, as their JSON, the records a
 * sink rejected after their batch was handed over, and saves a file as read once none of its
 * records is held and the sinks or the DLQ have them all. A file with a held record does not hold
 * back the others. A rejected record that cannot be traced to one of its batch stands for the whole
 * batch.
 */
final class EmittedFiles {

  /** Rejected records of the file in hand that wait in memory for its end. */
  static final int MAX_WAITING = 1000;

  private record Rejected(RecordFleakData record, String nodeId, String errorMessage) {}

  private static final class EmittedFile {
    final PendingFile file;
    final Set<List<RecordFleakData>> batches = weakSet();
    final Set<RecordFleakData> rejected = weakSet();
    boolean readAgain;
    DeliveryCheck handled;

    EmittedFile(PendingFile file) {
      this.file = file;
    }
  }

  // Weak keys compare by identity and hold a batch only while a sink may still reject its records
  private final Map<List<RecordFleakData>, EmittedFile> fileByBatch =
      new MapMaker().weakKeys().makeMap();
  private final SourceEventAcceptor eventAcceptor;
  private final DlqWriter dlqWriter;
  private final BiConsumer<PendingFile, List<PendingFile>> saveAsRead;
  private final List<EmittedFile> unsaved = new ArrayList<>();
  private final List<Rejected> waiting = new ArrayList<>();
  private EmittedFile current;
  private boolean written;
  private RuntimeException failure;

  /**
   * @param saveAsRead is given the file and those before or after it that are not saved yet
   */
  EmittedFiles(
      SourceEventAcceptor eventAcceptor,
      DlqWriter dlqWriter,
      BiConsumer<PendingFile, List<PendingFile>> saveAsRead) {
    this.eventAcceptor = eventAcceptor;
    this.dlqWriter = dlqWriter;
    this.saveAsRead = saveAsRead;
  }

  private static <T> Set<T> weakSet() {
    return Collections.newSetFromMap(new MapMaker().weakKeys().makeMap());
  }

  void start(PendingFile file) {
    current = new EmittedFile(file);
  }

  void accept(List<RecordFleakData> batch) {
    fileByBatch.put(batch, current);
    current.batches.add(batch);
    eventAcceptor.accept(batch);
    // Taken now, so the batches behind them are not held until the file ends
    deadLetter(eventAcceptor.takeKnownRejectedInputs());
  }

  /** The current file is read again next run, which rejects its records again. */
  void readCurrentAgain() {
    current.readAgain = true;
    waiting.clear();
  }

  void finishCurrent() {
    waiting.forEach(this::write);
    waiting.clear();
    current.handled = eventAcceptor.markHandled(current.batches);
    unsaved.add(current);
    saveHandled();
  }

  boolean allSaved() {
    return unsaved.isEmpty();
  }

  void saveHandled() {
    List<EmittedFile> handled =
        unsaved.stream().filter(file -> file.handled.isDelivered()).toList();
    if (!handled.isEmpty()) {
      // After the checks, so the rejections are complete for these files
      deadLetter(eventAcceptor.takeRejectedInputs());
    }
    if (failure != null) {
      throw failure;
    }
    if (written) {
      dlqWriter.flush();
      written = false;
    }
    for (EmittedFile file : handled) {
      unsaved.remove(file);
      saveAsRead.accept(file.file, unsaved.stream().map(other -> other.file).toList());
    }
  }

  /** A failed write is kept for {@link #saveHandled}: thrown here it would fail the next batch. */
  private void deadLetter(List<RejectedInput> rejections) {
    for (RejectedInput rejection : rejections) {
      EmittedFile file = fileByBatch.get(rejection.input());
      if (file == null || file.readAgain) {
        continue;
      }
      boolean traced = rejection.input().stream().anyMatch(r -> r == rejection.written());
      for (RecordFleakData record : traced ? List.of(rejection.written()) : rejection.input()) {
        if (!file.rejected.add(record)) {
          continue;
        }
        Rejected rejected = new Rejected(record, rejection.nodeId(), rejection.errorMessage());
        if (file == current && file.handled == null && waiting.size() < MAX_WAITING) {
          waiting.add(rejected);
        } else {
          write(file, rejected);
        }
      }
    }
  }

  private void write(Rejected rejected) {
    write(current, rejected);
  }

  private void write(EmittedFile file, Rejected rejected) {
    if (failure != null) {
      return;
    }
    byte[] json = RecordJsonEncoder.encodeWithin(rejected.record(), UnitRun.MAX_RECORD_ENTRY_BYTES);
    try {
      dlqWriter.writeToDlq(
          System.currentTimeMillis(),
          new SerializedEvent(
              null,
              json == null ? new byte[0] : json,
              Map.of(METADATA_FS_SOURCE_URN, file.file.entry().key().urn())),
          json == null
              ? rejected.errorMessage() + UnitRun.RECORD_OVER_CAP
              : rejected.errorMessage(),
          rejected.nodeId());
      written = true;
    } catch (RuntimeException e) {
      failure = e;
    }
  }
}
