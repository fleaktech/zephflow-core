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

import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.lib.commands.fssource.checkpoint.CheckpointClient;
import io.fleak.zephflow.lib.commands.fssource.checkpoint.FsCheckpoint;
import io.fleak.zephflow.lib.commands.fssource.checkpoint.FsCheckpointStore;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Saves a file's checkpoint only once the sinks have delivered every record handed over before it,
 * so a sink that holds records in memory never has them checkpointed away.
 */
final class DeferredCheckpoints {

  private record Pending(DeliveryCheck delivery, String sourceId, FsCheckpoint checkpoint) {}

  private final Deque<Pending> pending = new ArrayDeque<>();
  private final CheckpointClient checkpointClient;
  private final Runnable deadLetterRejections;

  /**
   * @param deadLetterRejections runs before each save, so that a file is not passed before its
   *     rejected records are stored
   */
  DeferredCheckpoints(CheckpointClient checkpointClient, Runnable deadLetterRejections) {
    this.checkpointClient = checkpointClient;
    this.deadLetterRejections = deadLetterRejections;
  }

  boolean isEmpty() {
    return pending.isEmpty();
  }

  void add(DeliveryCheck delivery, String sourceId, FsCheckpoint checkpoint) {
    pending.addLast(new Pending(delivery, sourceId, checkpoint));
    saveDelivered();
  }

  // In the order taken: each checkpoint of a bucket extends the one saved before it
  void saveDelivered() {
    while (!pending.isEmpty() && pending.peekFirst().delivery().isDelivered()) {
      deadLetterRejections.run();
      save(pending.pollFirst());
    }
  }

  void saveAll(SourceEventAcceptor eventAcceptor) throws Exception {
    if (pending.isEmpty()) {
      return;
    }
    eventAcceptor.markDelivery().awaitDelivered();
    while (!pending.isEmpty()) {
      save(pending.pollFirst());
    }
  }

  private void save(Pending entry) {
    FsCheckpointStore.save(checkpointClient, entry.sourceId(), entry.checkpoint());
  }
}
