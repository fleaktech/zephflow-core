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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.lib.deadletter.DeadLetter;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

class WriteNowWaitsForStorageTest {
  private static final List<DeadLetter> DEAD_LETTERS =
      List.of(
          DeadLetter.newBuilder()
              .setProcessingTimestamp(1L)
              .setErrorMessage("msg")
              .setNodeId("node")
              .build());

  enum Store {
    S3("s3://dlq"),
    GCS("gs://dlq");

    private final String destination;

    Store(String destination) {
      this.destination = destination;
    }
  }

  private final AtomicInteger failuresLeft = new AtomicInteger();
  private final AtomicInteger attempts = new AtomicInteger();
  private volatile IntConsumer onAttempt = attempt -> {};
  private final CountDownLatch attempted = new CountDownLatch(1);
  private final FleakCounter failedWrites = mock(FleakCounter.class);

  @ParameterizedTest
  @EnumSource(Store.class)
  void aLimitedWriterReportsTheOutageAndStoresOnceItEnds(Store store) throws Exception {
    failuresLeft.set(2);
    DlqWriter writer = writer(store);
    writer.limitRetries(Duration.ofMinutes(1));

    writer.writeNow(DEAD_LETTERS);

    assertEquals(3, attempts.get());
    verify(failedWrites).increase(2, Map.of());
  }

  @ParameterizedTest
  @EnumSource(Store.class)
  void aLimitedWriterFailsWithTheStorageOnceTheLimitPasses(Store store) {
    failuresLeft.set(Integer.MAX_VALUE);
    DlqWriter writer = writer(store);
    writer.limitRetries(Duration.ofHours(1));
    onAttempt =
        attempt -> {
          if (attempt == 2) {
            writer.limitRetries(Duration.ZERO);
          }
        };

    DeadLetterNotStoredException failure =
        assertThrows(DeadLetterNotStoredException.class, () -> writer.writeNow(DEAD_LETTERS));

    assertTrue(
        failure
            .getMessage()
            .startsWith("Dead letters could not be written to " + store.destination + " within"),
        failure.getMessage());
    verify(failedWrites).increase(2, Map.of());
  }

  @ParameterizedTest
  @EnumSource(Store.class)
  void aStopEndsTheWait(Store store) throws Exception {
    failuresLeft.set(Integer.MAX_VALUE);
    DlqWriter writer = writer(store);
    writer.limitRetries(Duration.ofMinutes(1));
    Thread stop =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    attempted.await();
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                  }
                  writer.stopRetrying();
                });

    DeadLetterNotStoredException failure =
        assertTimeoutPreemptively(
            Duration.ofSeconds(10),
            () ->
                assertThrows(
                    DeadLetterNotStoredException.class, () -> writer.writeNow(DEAD_LETTERS)));

    assertTrue(failure.getMessage().contains("before the source stopped"), failure.getMessage());
    stop.join();
  }

  @ParameterizedTest
  @EnumSource(Store.class)
  void anInterruptEndsTheWaitAndStaysSet(Store store) {
    failuresLeft.set(Integer.MAX_VALUE);
    DlqWriter writer = writer(store);
    writer.limitRetries(Duration.ofHours(1));
    Thread caller = Thread.currentThread();
    onAttempt = attempt -> caller.interrupt();

    DeadLetterNotStoredException failure =
        assertThrows(DeadLetterNotStoredException.class, () -> writer.writeNow(DEAD_LETTERS));

    assertTrue(Thread.interrupted());
    assertTrue(
        failure.getMessage().contains("before the thread was interrupted"), failure.getMessage());
  }

  @ParameterizedTest
  @EnumSource(Store.class)
  void aWriterWithoutALimitGivesUpAfterAFewAttempts(Store store) {
    failuresLeft.set(Integer.MAX_VALUE);

    assertThrows(outage(store).getClass(), () -> writer(store).writeNow(DEAD_LETTERS));

    verifyNoInteractions(failedWrites);
  }

  private static RuntimeException outage(Store store) {
    return store == Store.S3
        ? SdkClientException.create("storage down")
        : new StorageException(503, "storage down");
  }

  private Object put(Store store) {
    onAttempt.accept(attempts.incrementAndGet());
    attempted.countDown();
    if (failuresLeft.getAndDecrement() > 0) {
      throw outage(store);
    }
    return null;
  }

  private DlqWriter writer(Store store) {
    if (store == Store.S3) {
      S3Client client = mock(S3Client.class);
      when(client.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
          .thenAnswer(call -> put(store));
      return new S3DlqWriter(
          client,
          "dlq",
          100,
          600_000,
          "prefix",
          "dead-letters",
          "deadletter",
          mock(FleakCounter.class),
          failedWrites,
          S3DlqWriter.STORAGE_UPLOADS);
    }
    Storage storage = mock(Storage.class);
    when(storage.create(any(BlobInfo.class), any(byte[].class))).thenAnswer(call -> put(store));
    return new GcsDlqWriter(
        storage,
        "dlq",
        100,
        600_000,
        "prefix",
        "dead-letters",
        "deadletter",
        mock(FleakCounter.class),
        failedWrites);
  }
}
