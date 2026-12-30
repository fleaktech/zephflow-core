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

import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import java.lang.ref.WeakReference;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class UnconfirmedInputsTest {

  @Test
  void aSourceRecordNoSinkHoldsIsFreedWhileItsCommitStillWaits() {
    UnconfirmedInputs<Object> inputs = new UnconfirmedInputs<>();
    WeakReference<Object> sourceRecord = addOne(inputs);

    assertTimeoutPreemptively(
        Duration.ofSeconds(20),
        () -> {
          while (sourceRecord.get() != null) {
            System.gc();
            addOne(inputs);
          }
        });
  }

  private static WeakReference<Object> addOne(UnconfirmedInputs<Object> inputs) {
    Object sourceRecord = new Object();
    inputs.add(List.of((RecordFleakData) FleakData.wrap(Map.of("id", 1))), sourceRecord);
    return new WeakReference<>(sourceRecord);
  }
}
