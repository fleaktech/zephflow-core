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
 * A sink that can return from a write before the target system confirms it, provided the source
 * waits for those confirmations before committing its read position.
 */
public interface CommitBarrierSink {

  /** Allows writes to return before confirmation. Called before the sink is initialized. */
  void deferDeliveryConfirmation();

  /**
   * Waits for every write made so far to be confirmed or rejected.
   *
   * @throws Exception if some write may not have been delivered and the source must not commit
   */
  void awaitDeliveryConfirmation() throws Exception;

  /**
   * Marks every write made so far, for a source that commits the matching read position only once
   * the returned check reports them delivered. The default waits for confirmation now.
   *
   * @throws Exception if some write may not have been delivered and the source must not commit
   */
  default DeliveryCheck markDelivery() throws Exception {
    awaitDeliveryConfirmation();
    return DeliveryCheck.DELIVERED;
  }

  /**
   * Whether closing the sink cuts off a write that another thread is waiting for, instead of giving
   * it time to end. Such a write must have ended before the sink closes.
   */
  default boolean closeCutsOffWrites() {
    return false;
  }

  /**
   * Names the input behind the writes that follow, so a write rejected after it returned can be
   * traced to that input. Null for writes no input stands behind.
   */
  default void attributeWritesTo(List<RecordFleakData> input) {}

  /**
   * Returns, once each, the attributed writes the target system rejected for what they hold after
   * the write returned. Complete for every write made so far once {@link
   * #awaitDeliveryConfirmation} has returned or the check from {@link #markDelivery} reports them
   * delivered.
   */
  default List<RejectedWrite> takeRejectedWrites() {
    return List.of();
  }

  /**
   * As {@link #takeRejectedWrites}, also once the sink is closed and with the writes rejected after
   * termination started. Only for a source that will not read their inputs again.
   */
  default List<RejectedWrite> takeLastRejectedWrites() {
    return takeRejectedWrites();
  }

  /**
   * How many records the sink took and neither delivered, returned as failed nor handed out as
   * rejected. Records rejected for what they hold do not count unless they can still be taken.
   * Final once the sink is closed: until then it may still deliver them.
   */
  default long undeliveredWrites() {
    return 0;
  }

  /**
   * A write the target system rejected, with the input given to {@link #attributeWritesTo} and the
   * record handed to the sink, which is one of the input's unless a node before the sink made it.
   */
  record RejectedWrite(List<RecordFleakData> input, RecordFleakData written, String errorMessage) {}
}
