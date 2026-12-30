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
package io.fleak.zephflow.api;

import io.fleak.zephflow.api.structure.RecordFleakData;
import java.util.List;

/**
 * A command that releases records of earlier inputs. It says where each one came from, so that one
 * a sink rejects is dead-lettered as itself and not as the input that happened to release it.
 */
public interface RecordHolder extends EndOfInputFlushable {

  /**
   * Names the input behind the records processed next: its list, by identity. Not called when
   * nothing traces rejected records.
   */
  void holdFor(List<RecordFleakData> input);

  /** Where a released record came from; null for one that was passed through or is not traced. */
  Origin originOf(RecordFleakData released);

  /** The inputs, as given to {@link #holdFor}, of the records held now. */
  List<List<RecordFleakData>> heldInputs();

  /** The input a released record was held for, and the record as the command received it. */
  record Origin(List<RecordFleakData> input, RecordFleakData held) {}
}
