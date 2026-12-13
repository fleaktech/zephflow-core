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

import java.util.List;

/**
 * Covers the writes a sink had taken when a commit barrier marked them, and reports when all of
 * them have been delivered: sent to the destination, kept in a local store, or rejected as errors.
 * A write that fails once termination starts or the sink closes is given up on and never delivered,
 * so the source reads it again.
 */
public interface DeliveryCheck {

  DeliveryCheck DELIVERED =
      new DeliveryCheck() {
        @Override
        public boolean isDelivered() {
          return true;
        }

        @Override
        public void awaitDelivered() {}
      };

  /** Whether every covered write has been delivered. Safe to call repeatedly. */
  boolean isDelivered();

  /**
   * Sends covered writes that are still held now and waits until every one is delivered. Throws
   * {@link DeliveryNotConfirmedException} once a covered write can never be delivered.
   */
  void awaitDelivered() throws Exception;

  static DeliveryCheck allOf(List<DeliveryCheck> checks) {
    List<DeliveryCheck> pending = checks.stream().filter(check -> check != DELIVERED).toList();
    if (pending.isEmpty()) {
      return DELIVERED;
    }
    if (pending.size() == 1) {
      return pending.getFirst();
    }
    return new DeliveryCheck() {
      @Override
      public boolean isDelivered() {
        for (DeliveryCheck check : pending) {
          if (!check.isDelivered()) {
            return false;
          }
        }
        return true;
      }

      @Override
      public void awaitDelivered() throws Exception {
        for (DeliveryCheck check : pending) {
          check.awaitDelivered();
        }
      }
    };
  }
}
