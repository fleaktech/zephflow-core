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
package io.fleak.zephflow.lib.commands.sink;

import io.fleak.zephflow.api.structure.RecordFleakData;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

final class DeliveryTracker<E> {

  // Records are tracked by identity: two equal records written twice are two deliveries.
  private final Map<E, Long> writeByRecord = new IdentityHashMap<>();
  private final TreeMap<Long, Integer> undeliveredByWrite = new TreeMap<>();
  private final Map<Long, List<RecordFleakData>> inputByWrite = new HashMap<>();
  private long lastWrite;
  private long firstUndeliverableWrite = Long.MAX_VALUE;
  private long deliveredOfUndeliverableBatches;

  /** {@code input} is the source input behind the write, or null when it need not be traced. */
  synchronized void accepted(List<E> records, List<RecordFleakData> input) {
    if (records.isEmpty()) {
      return;
    }
    lastWrite++;
    for (E record : records) {
      writeByRecord.put(record, lastWrite);
    }
    undeliveredByWrite.put(lastWrite, records.size());
    if (input != null) {
      inputByWrite.put(lastWrite, input);
    }
  }

  synchronized void finished(List<E> batch) {
    for (E record : batch) {
      Long write = writeByRecord.remove(record);
      if (write != null) {
        Integer left =
            undeliveredByWrite.computeIfPresent(write, (key, n) -> n == 1 ? null : n - 1);
        if (left == null) {
          inputByWrite.remove(write);
        }
      }
    }
    notifyAll();
  }

  /** The input behind an unfinished record's write, or null. */
  synchronized List<RecordFleakData> inputOf(E record) {
    return inputByWrite.get(writeByRecord.get(record));
  }

  /**
   * The batch will never be delivered in full: its records stay undelivered and waiters stop
   * waiting.
   */
  synchronized void undeliverable(List<E> batch, int failedRecords) {
    deliveredOfUndeliverableBatches += Math.max(0, batch.size() - failedRecords);
    for (E record : batch) {
      Long write = writeByRecord.get(record);
      if (write != null) {
        firstUndeliverableWrite = Math.min(firstUndeliverableWrite, write);
      }
    }
    notifyAll();
  }

  synchronized long mark() {
    return lastWrite;
  }

  synchronized boolean isDeliveredThrough(long mark) {
    return undeliveredByWrite.isEmpty() || undeliveredByWrite.firstKey() > mark;
  }

  /** Returns false once a write up to {@code mark} can never be delivered. */
  synchronized boolean awaitDeliveredThrough(long mark) throws InterruptedException {
    while (!isDeliveredThrough(mark)) {
      if (firstUndeliverableWrite <= mark) {
        return false;
      }
      wait();
    }
    return true;
  }

  synchronized int undeliveredRecords() {
    return writeByRecord.size();
  }

  /** As {@link #undeliveredRecords}, without those delivered in a batch that failed in part. */
  synchronized long neverDelivered() {
    return writeByRecord.size() - deliveredOfUndeliverableBatches;
  }
}
