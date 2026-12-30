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

import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.SourceEventAcceptor;
import java.util.ArrayDeque;
import java.util.Deque;
import lombok.extern.slf4j.Slf4j;

@Slf4j
final class DeferredCommits {

  private record Pending(DeliveryCheck delivery, Fetcher.Position position) {}

  private final Deque<Pending> pending = new ArrayDeque<>();

  /**
   * @param deadLetterRejections stores what the sinks rejected; run once records are delivered and
   *     before their position is committed, which it prevents by throwing
   */
  void add(DeliveryCheck delivery, Fetcher.Position position, Runnable deadLetterRejections) {
    pending.addLast(new Pending(delivery, position));
    commitDelivered(deadLetterRejections);
  }

  // Each position covers only the partitions read since the one before, so every one is committed
  void commitDelivered(Runnable deadLetterRejections) {
    while (!pending.isEmpty() && pending.peekFirst().delivery().isDelivered()) {
      deadLetterRejections.run();
      commit(pending.pollFirst().position());
    }
  }

  boolean isEmpty() {
    return pending.isEmpty();
  }

  void commitAll(SourceEventAcceptor sourceEventAcceptor, Runnable deadLetterRejections)
      throws Exception {
    sourceEventAcceptor.markDelivery().awaitDelivered();
    deadLetterRejections.run();
    while (!pending.isEmpty()) {
      commit(pending.pollFirst().position());
    }
  }

  private static void commit(Fetcher.Position position) {
    try {
      position.commit();
    } catch (Exception e) {
      log.error("failed to commit", e);
    }
  }
}
