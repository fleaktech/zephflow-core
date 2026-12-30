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
import io.fleak.zephflow.api.SourceEventAcceptor.RejectedInput;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.filedecode.UnitRun;
import io.fleak.zephflow.lib.commands.source.RecordJsonEncoder;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Dead-letters, as their JSON, the records of files read so far that a sink rejected after their
 * batch was handed over. A rejected record that cannot be traced to one of its batch stands for the
 * whole batch.
 */
final class EmittedFiles {

  private static final class EmittedFile {
    final String urn;
    final Set<RecordFleakData> deadLettered = Collections.newSetFromMap(new IdentityHashMap<>());
    boolean readAgain;

    EmittedFile(String urn) {
      this.urn = urn;
    }
  }

  // Weak keys compare by identity and hold a batch only while a sink may still reject its records
  private final Map<List<RecordFleakData>, EmittedFile> fileByBatch =
      new MapMaker().weakKeys().makeMap();
  private final DlqWriter dlqWriter;
  private EmittedFile current;
  private RuntimeException failure;

  EmittedFiles(DlqWriter dlqWriter) {
    this.dlqWriter = dlqWriter;
  }

  void start(String urn) {
    current = new EmittedFile(urn);
  }

  void add(List<RecordFleakData> batch) {
    fileByBatch.put(batch, current);
  }

  /** The current file is read again next run, which rejects its records again. */
  void readCurrentAgain() {
    current.readAgain = true;
  }

  /** Once a rejection could not be stored, every later call fails too: it is not reported again. */
  void deadLetter(List<RejectedInput> rejections) {
    if (failure != null) {
      throw failure;
    }
    try {
      boolean written = false;
      for (RejectedInput rejection : rejections) {
        EmittedFile file = fileByBatch.get(rejection.input());
        if (file == null || file.readAgain) {
          continue;
        }
        boolean traced = rejection.input().stream().anyMatch(r -> r == rejection.written());
        for (RecordFleakData record : traced ? List.of(rejection.written()) : rejection.input()) {
          if (file.deadLettered.add(record)) {
            write(file, record, rejection);
            written = true;
          }
        }
      }
      if (written) {
        dlqWriter.flush();
      }
    } catch (RuntimeException e) {
      failure = e;
      throw e;
    }
  }

  private void write(EmittedFile file, RecordFleakData record, RejectedInput rejection) {
    byte[] json = RecordJsonEncoder.encodeWithin(record, UnitRun.MAX_RECORD_ENTRY_BYTES);
    dlqWriter.writeToDlq(
        System.currentTimeMillis(),
        new SerializedEvent(
            null, json == null ? new byte[0] : json, Map.of(METADATA_FS_SOURCE_URN, file.urn)),
        json == null
            ? rejection.errorMessage() + UnitRun.RECORD_OVER_CAP
            : rejection.errorMessage(),
        rejection.nodeId());
  }
}
