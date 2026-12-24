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
package io.fleak.zephflow.lib.dlq;

import static io.fleak.zephflow.lib.dlq.S3DlqWriterHungStoreTest.event;
import static io.fleak.zephflow.lib.dlq.S3DlqWriterHungStoreTest.writer;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import io.fleak.zephflow.api.metric.FleakCounter;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

class S3DlqWriterDeadlineTest {
  private final FleakCounter unwrittenDeadLetterCounter = mock(FleakCounter.class);

  @Test
  void anAttemptOnAStoreThatNeverAnswersEndsSoTheRetryLimitHolds() throws Exception {
    try (HungS3Server store = new HungS3Server();
        DlqWriter writer = writer(store.endpoint(), 1, unwrittenDeadLetterCounter)) {
      writer.open();
      writer.limitRetries(Duration.ofSeconds(20));
      long elapsedMillis =
          assertTimeoutPreemptively(
              Duration.ofSeconds(60),
              () -> {
                long start = System.nanoTime();
                assertThrows(
                    DeadLetterNotStoredException.class,
                    () -> writer.writeToDlq(1L, event(new byte[10_000_000]), "error", "node-1"));
                return Duration.ofNanos(System.nanoTime() - start).toMillis();
              });

      assertTrue(store.receivedRequest(), "The client never sent a request to the silent store");
      assertTrue(elapsedMillis < 40_000, "gave up after " + elapsedMillis + " ms");
      verify(unwrittenDeadLetterCounter).increase(1, Map.of());
    }
  }

  @Test
  void closeCountsBufferedDeadLettersAsNotWrittenOnceItsDeadlinePasses() throws Exception {
    try (HungS3Server store = new HungS3Server()) {
      DlqWriter writer = writer(store.endpoint(), 100, unwrittenDeadLetterCounter);
      writer.open();
      writer.writeToDlq(1L, event("a".getBytes()), "error", "node-1");
      writer.writeToDlq(2L, event("b".getBytes()), "error", "node-1");

      long elapsedMillis =
          assertTimeoutPreemptively(
              Duration.ofSeconds(90),
              () -> {
                long start = System.nanoTime();
                writer.close();
                return Duration.ofNanos(System.nanoTime() - start).toMillis();
              });

      assertTrue(store.receivedRequest(), "The client never sent a request to the silent store");
      assertTrue(elapsedMillis < 40_000, "closed after " + elapsedMillis + " ms");
      verify(unwrittenDeadLetterCounter).increase(2, Map.of());
    }
  }
}
