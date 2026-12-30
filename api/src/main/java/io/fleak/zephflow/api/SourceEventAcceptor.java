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
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.function.Consumer;

/**
 * Takes the records a source reads. {@link #accept} throws {@link PipelineTerminatedException} once
 * the pipeline has been terminated.
 */
public interface SourceEventAcceptor extends Consumer<List<RecordFleakData>> {
  void terminate() throws Exception;

  /**
   * Called before the source commits its read position. Throws {@link
   * DeliveryNotConfirmedException} if records handed over so far may not have reached their sinks,
   * in which case the source must stop without committing and, unless it was stopping anyway, let
   * the exception end the run.
   */
  default void beforeCommit() {}

  /**
   * Called when the source reaches a read position it can commit later, after newer fetches. The
   * returned check reports when the records handed over so far have reached their sinks; the source
   * commits the position only then. Throws as {@link #beforeCommit} does.
   */
  default DeliveryCheck markDelivery() {
    beforeCommit();
    return DeliveryCheck.DELIVERED;
  }

  /**
   * As {@link #markDelivery}, but reports delivery only once no node holds a record handed over so
   * far. Never does for a record still held when the pipeline starts to terminate.
   */
  default DeliveryCheck markHandled() {
    return markDelivery();
  }

  /**
   * As {@link #markHandled()}, but waits for the held records of {@code inputs} only: lists given
   * to {@link #accept}, by identity.
   */
  default DeliveryCheck markHandled(Collection<List<RecordFleakData>> inputs) {
    return markDelivery();
  }

  /**
   * Returns, once each, the inputs a sink rejected a record of after {@link #accept} returned. The
   * source calls it after {@link #beforeCommit}, or once the check from {@link #markDelivery}
   * reports delivery, and dead-letters the source records behind these inputs before it commits
   * past them.
   */
  default List<RejectedInput> takeRejectedInputs() {
    return List.of();
  }

  /**
   * As {@link #takeRejectedInputs}, for a source with no commit to hold back: the rejections known
   * so far, also once the sinks are closed.
   */
  default List<RejectedInput> takeKnownRejectedInputs() {
    return takeRejectedInputs();
  }

  /**
   * Called after {@link #terminate} by a source that does not read its records again and that
   * nobody stopped: the rejections that arrived while the sinks closed.
   */
  default List<RejectedInput> takeLastRejectedInputs() {
    return List.of();
  }

  /**
   * Called once the source hands over no more records, while rejected ones can still be
   * dead-lettered. Starts releasing the records that nodes hold and sending what the sinks hold,
   * and returns without waiting; {@link #terminate} waits for what is still being written, as for
   * any write.
   *
   * @return done once every sink has delivered or rejected what it was given
   */
  default Future<?> finishWrites() {
    return CompletableFuture.completedFuture(null);
  }

  /**
   * Called after {@link #terminate} by a source that does not read its records again and that
   * nobody stopped. Throws {@link RecordsNotDeliveredException} if a sink took records that it
   * neither delivered nor reported as rejected.
   */
  default void checkLastWrites() {}

  /**
   * Whether the pipeline has nodes that can hold records of earlier inputs, holding any now or not.
   * A source can have committed those inputs already, so it calls {@link #finishWrites} then even
   * when it has nothing left to commit.
   */
  default boolean holdsRecords() {
    return false;
  }

  /**
   * The list given to {@link #accept}, by identity, the record the sink was handed for it, which is
   * one of the list's unless a node before the sink made it, and the sink that rejected it.
   */
  record RejectedInput(
      List<RecordFleakData> input, RecordFleakData written, String nodeId, String errorMessage) {}
}
