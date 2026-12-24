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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import io.fleak.zephflow.api.SourceCommand;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.lib.commands.source.BatchCommitStrategy;
import io.fleak.zephflow.lib.commands.source.CommitStrategy;
import io.fleak.zephflow.lib.commands.source.Fetcher;
import io.fleak.zephflow.lib.commands.source.SimpleSourceCommand;
import io.fleak.zephflow.lib.commands.source.SourceLoopHarness;
import io.fleak.zephflow.lib.deadletter.DeadLetter;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

/** A streaming source over a real dead-letter writer whose storage goes down and comes back. */
class SourceWaitsForDeadLetterStorageTest {
  private static final SerializedEvent EVENT = new SerializedEvent(null, "bad".getBytes(), null);

  enum Store {
    S3,
    GCS
  }

  private final AtomicBoolean storageDown = new AtomicBoolean(true);
  private final AtomicBoolean storageHangs = new AtomicBoolean();
  private final AtomicInteger stored = new AtomicInteger();
  private final FleakCounter failedWrites = mock(FleakCounter.class);
  private final AtomicInteger commits = new AtomicInteger();
  private int batchSize = 100;
  private final CountDownLatch attempted = new CountDownLatch(1);
  private final CountDownLatch release = new CountDownLatch(1);
  private SimpleSourceCommand<SerializedEvent> source;
  private Thread run;

  @AfterEach
  void tearDown() throws Exception {
    storageDown.set(false);
    release.countDown();
    if (source != null) {
      source.requestStop();
    }
    if (run != null) {
      run.join(20_000);
    }
  }

  @ParameterizedTest
  @EnumSource(Store.class)
  void doesNotCommitPastAFailedRecordUntilItsDeadLetterIsStored(Store store) throws Exception {
    start(store);
    assertTrue(attempted.await(5, TimeUnit.SECONDS));

    Thread.sleep(4_500);
    assertEquals(0, commits.get(), "committed while the dead letter was not stored");
    assertTrue(run.isAlive(), "the run ended during the outage");
    verify(failedWrites).increase(2, Map.of());
    verify(failedWrites, atLeast(1)).increase(1, Map.of());

    storageDown.set(false);
    long deadline = System.nanoTime() + Duration.ofSeconds(12).toNanos();
    while (commits.get() == 0 && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
    assertEquals(1, stored.get());
    assertEquals(1, commits.get());
    assertTrue(run.isAlive(), "the run did not go on after the outage");
  }

  @ParameterizedTest
  @EnumSource(Store.class)
  void stopsWithinTheStopTimeWithoutCommittingWhileTheStorageHangs(Store store) throws Exception {
    storageHangs.set(true);
    start(store);
    assertTrue(attempted.await(5, TimeUnit.SECONDS));

    source.requestStop();

    assertTimeoutPreemptively(Duration.ofSeconds(8), () -> run.join());
    assertFalse(run.isAlive());
    assertEquals(0, commits.get());
  }

  @Test
  void aFailureTheNextAttemptMakesGoodIsNotReported() throws Exception {
    start(Store.S3);
    assertTrue(attempted.await(5, TimeUnit.SECONDS));
    storageDown.set(false);

    long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    while (commits.get() == 0 && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
    assertEquals(1, commits.get());
    verifyNoInteractions(failedWrites);
  }

  @ParameterizedTest
  @EnumSource(Store.class)
  void aStreamingSourceWithoutCommitsGoesOnToTheRecordsBehind(Store store) throws Exception {
    batchSize = 1;
    CountDownLatch readOn = new CountDownLatch(1);
    @SuppressWarnings("unchecked")
    Fetcher<SerializedEvent> fetcher = mock(Fetcher.class);
    when(fetcher.fetch())
        .thenReturn(List.of(EVENT))
        .thenAnswer(
            call -> {
              readOn.countDown();
              return List.of();
            });
    CommitStrategy strategy = BatchCommitStrategy.ofBatchSize(100);
    when(fetcher.commitStrategy()).thenReturn(strategy);

    start(store, fetcher);

    assertTrue(readOn.await(12, TimeUnit.SECONDS), "the source waits for the storage");
    assertTrue(run.isAlive(), "the run ended during the outage");
    verify(failedWrites).increase(2, Map.of());
  }

  @Test
  void anErrorDuringAnUploadEndsTheSourceWithoutACommit() throws Exception {
    DlqWriter writer = s3Writer();
    DeadLetter unserializable = mock(DeadLetter.class);
    when(unserializable.get(anyInt())).thenThrow(new OutOfMemoryError("test"));
    when(unserializable.getSchema()).thenThrow(new OutOfMemoryError("test"));

    assertThrows(
        OutOfMemoryError.class,
        () -> {
          writer.doWrite(unserializable);
          writer.flush();
        });

    assertThrows(DeadLetterNotStoredException.class, writer::flush);
  }

  @Test
  void aBatchRunWithoutCommitsFailsWithTheStorageError() {
    @SuppressWarnings("unchecked")
    Fetcher<SerializedEvent> fetcher = mock(Fetcher.class);
    when(fetcher.fetch()).thenReturn(List.of(EVENT));
    when(fetcher.isExhausted()).thenReturn(true);
    CommitStrategy strategy = BatchCommitStrategy.ofBatchSize(100);
    when(fetcher.commitStrategy()).thenReturn(strategy);
    AtomicReference<Duration> limit = new AtomicReference<>();
    source =
        SourceLoopHarness.source(
            fetcher,
            SourceLoopHarness.oneEventPerRecord(),
            record -> record,
            s3Writer(limit::set),
            SourceCommand.SourceType.BATCH);

    DeadLetterNotStoredException failure =
        assertThrows(
            DeadLetterNotStoredException.class,
            () -> source.execute("user", SourceLoopHarness.failing(record -> true)));

    assertTrue(failure.getMessage().contains("SdkClientException"), failure.getMessage());
    assertEquals(Duration.ofMinutes(15), limit.get());
  }

  private void start(Store store) {
    @SuppressWarnings("unchecked")
    Fetcher<SerializedEvent> fetcher = mock(Fetcher.class);
    when(fetcher.fetch()).thenReturn(List.of(EVENT, EVENT)).thenReturn(List.of());
    when(fetcher.committer()).thenReturn(commits::incrementAndGet);
    CommitStrategy strategy = BatchCommitStrategy.ofBatchSize(100);
    when(fetcher.commitStrategy()).thenReturn(strategy);
    start(store, fetcher);
  }

  private void start(Store store, Fetcher<SerializedEvent> fetcher) {
    DlqWriter writer = store == Store.S3 ? s3Writer() : gcsWriter();
    writer.open();
    source =
        SourceLoopHarness.source(
            fetcher,
            SourceLoopHarness.oneEventPerRecord(),
            record -> record,
            writer,
            SourceCommand.SourceType.STREAMING);
    run =
        new Thread(
            () -> {
              try {
                source.execute("user", SourceLoopHarness.failing(record -> record == 1));
              } catch (RuntimeException stopped) {
                // The run may end as failed; the tests look at what it committed
              }
            });
    run.setDaemon(true);
    run.start();
  }

  private void put(RuntimeException outage) throws InterruptedException {
    attempted.countDown();
    if (storageHangs.get()) {
      release.await();
    }
    if (storageDown.get()) {
      throw outage;
    }
    stored.incrementAndGet();
  }

  private DlqWriter s3Writer() {
    return s3Writer(limit -> {});
  }

  /** Gives up after 2 s in place of any limit it is given, which goes to {@code limits}. */
  private DlqWriter s3Writer(Consumer<Duration> limits) {
    S3Client client = mock(S3Client.class);
    when(client.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
        .thenAnswer(
            call -> {
              put(SdkClientException.create("storage down"));
              return null;
            });
    return new S3DlqWriter(
        client,
        "dlq",
        batchSize,
        600_000,
        "prefix",
        "dead-letters",
        "deadletter",
        mock(FleakCounter.class),
        failedWrites,
        S3DlqWriter.STORAGE_UPLOADS) {
      @Override
      public void limitRetries(Duration limit) {
        limits.accept(limit);
        super.limitRetries(Duration.ofSeconds(2));
      }
    };
  }

  private DlqWriter gcsWriter() {
    Storage storage = mock(Storage.class);
    when(storage.create(any(BlobInfo.class), any(byte[].class)))
        .thenAnswer(
            call -> {
              put(new StorageException(503, "storage down"));
              return null;
            });
    return new GcsDlqWriter(
        storage,
        "dlq",
        batchSize,
        600_000,
        "prefix",
        "dead-letters",
        "deadletter",
        mock(FleakCounter.class),
        failedWrites);
  }
}
