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
package io.fleak.zephflow.api.execution;

import io.fleak.zephflow.api.structure.RecordFleakData;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;

/**
 * Optional passive observer for one streaming run. A provider reads its own instructions beside the
 * run stats. All data is borrowed for the callback, never modified or added to the payload. A
 * failure only invalidates observations. This has no authority over execution or commits.
 */
public interface RunObserver {
  void start(Path statsFile, String sourceId);

  /** Without instructions for this run, no other callback fires. */
  default boolean enabled() {
    return true;
  }

  void gap();

  void finish();

  void decoded(
      String topic, int partition, long offset, List<RecordFleakData> records, boolean failed);

  void processed(boolean complete);

  /** A record's actual children before flattening, including an empty result. */
  void scalarResult(
      String nodeId, RecordFleakData input, List<RecordFleakData> outputs, boolean failed);

  void dispatch(String nodeId, RecordFleakData input, String field, String key, String branch);

  /** The exact line a sink prepared for this record. */
  void prepared(String nodeId, RecordFleakData input, byte[] line);

  static void observe(RunObserver observer, Consumer<RunObserver> callback) {
    try {
      if (observer != null && observer.enabled()) callback.accept(observer);
    } catch (RuntimeException | LinkageError | AssertionError | StackOverflowError failure) {
      try {
        observer.gap();
      } catch (RuntimeException | LinkageError | AssertionError | StackOverflowError ignored) {
        // Do not log exceptions that might expose private input or interfere with execution.
      }
    }
  }
}
