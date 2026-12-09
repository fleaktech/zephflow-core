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
package io.fleak.zephflow.lib.commands.sqssource;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.AbstractBufferedFlusher;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.source.SimpleSourceCommand;
import io.fleak.zephflow.lib.commands.source.SourceLoopHarness;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;

/**
 * The SQS source deletes a message only once a sink that batches records in memory has written the
 * batch holding it, so a message the sink still holds stays on the queue.
 */
class SqsSourceBufferedSinkDeliveryTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(10);
  private static final String QUEUE_URL =
      "https://sqs.us-east-1.amazonaws.com/123456789012/test-queue";

  private final List<String> deleted = new CopyOnWriteArrayList<>();
  private final AtomicInteger receives = new AtomicInteger();
  private final BufferingFlusher flusher = new BufferingFlusher();
  private final AtomicInteger accepted = new AtomicInteger();
  private SimpleSourceCommand<SqsReceivedMessage> source;
  private Thread loop;

  @BeforeEach
  void startSource() {
    SqsClient sqsClient = mock(SqsClient.class);
    when(sqsClient.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenAnswer(
            call ->
                receives.getAndIncrement() == 0
                    ? received("r1", "r2", "r3")
                    : ReceiveMessageResponse.builder().build());
    when(sqsClient.deleteMessage(any(DeleteMessageRequest.class)))
        .thenAnswer(
            call -> {
              deleted.add(call.<DeleteMessageRequest>getArgument(0).receiptHandle());
              return DeleteMessageResponse.builder().build();
            });
    source =
        SourceLoopHarness.source(
            new SqsSourceFetcher(sqsClient, QUEUE_URL, 10, 0, 30),
            SourceLoopHarness.oneEventPerRecord(),
            null);
    loop = new Thread(() -> source.execute("user", sinkAcceptor()));
    loop.start();
  }

  @AfterEach
  void stopSource() throws InterruptedException {
    flusher.sendGate.countDown();
    source.requestStop();
    loop.join(TIMEOUT.toMillis());
    flusher.close();
  }

  @Test
  void messagesTheSinkStillHoldsAreNotDeleted() throws Exception {
    awaitTrue(() -> accepted.get() == 3);
    int receivesAfterHandling = receives.get();
    awaitTrue(() -> receives.get() >= receivesAfterHandling + 2);

    assertEquals(List.of(), deleted);
  }

  @Test
  void messagesAreDeletedOnceTheSinkHasWrittenTheirBatch() throws Exception {
    awaitTrue(() -> accepted.get() == 3);

    flusher.executeScheduledFlush();

    awaitTrue(() -> deleted.size() == 3);
    assertEquals(List.of("r1", "r2", "r3"), deleted);
  }

  @Test
  void messagesTheSinkIsStillWritingWhenTheSourceStopsStayOnTheQueue() throws Exception {
    awaitTrue(() -> accepted.get() == 3);
    flusher.sendGate = new CountDownLatch(1);
    CompletableFuture<Void> write = CompletableFuture.runAsync(flusher::executeScheduledFlush);
    assertTrue(flusher.sendStarted.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS));

    source.requestStop();
    loop.join(TIMEOUT.toMillis());
    flusher.sendGate.countDown();
    write.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

    assertFalse(loop.isAlive());
    assertEquals(List.of(), deleted);
  }

  @Test
  void pausingWritesTheHeldBatchAndDeletesItsMessagesFirst() throws Exception {
    awaitTrue(() -> accepted.get() == 3);

    source.requestPause();
    awaitTrue(source::isPaused);

    assertEquals(List.of(3), flusher.sentBatchSizes);
    assertEquals(List.of("r1", "r2", "r3"), deleted);
  }

  /** Hands records to the flusher as the DAG runner hands them to a buffered sink. */
  private SourceEventAcceptor sinkAcceptor() {
    return new SourceEventAcceptor() {
      @Override
      public void accept(List<RecordFleakData> records) {
        SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
            new SimpleSinkCommand.PreparedInputEvents<>();
        records.forEach(record -> events.add(record, record));
        try {
          flusher.flush(events, Map.of());
        } catch (Exception e) {
          throw new IllegalStateException(e);
        }
        accepted.incrementAndGet();
      }

      @Override
      public void beforeCommit() {
        try {
          flusher.awaitDeliveryConfirmation();
        } catch (Exception e) {
          throw new IllegalStateException(e);
        }
      }

      @Override
      public DeliveryCheck markDelivery() {
        return flusher.markDelivery();
      }

      @Override
      public void terminate() {}
    };
  }

  private static ReceiveMessageResponse received(String... receiptHandles) {
    List<Message> messages = new ArrayList<>();
    for (String handle : receiptHandles) {
      messages.add(Message.builder().body("{}").messageId(handle).receiptHandle(handle).build());
    }
    return ReceiveMessageResponse.builder().messages(messages).build();
  }

  private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TIMEOUT.toNanos();
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out");
      Thread.sleep(10);
    }
  }

  private static final class BufferingFlusher extends AbstractBufferedFlusher<RecordFleakData> {
    private final List<Integer> sentBatchSizes = new CopyOnWriteArrayList<>();
    private final CountDownLatch sendStarted = new CountDownLatch(1);
    private volatile CountDownLatch sendGate = new CountDownLatch(0);

    BufferingFlusher() {
      super(
          null,
          null,
          "sink",
          mock(FleakCounter.class),
          mock(FleakCounter.class),
          mock(FleakCounter.class));
    }

    @Override
    protected int getBatchSize() {
      return 100;
    }

    @Override
    protected SimpleSinkCommand.FlushResult doFlush(
        List<Pair<RecordFleakData, RecordFleakData>> batch) throws Exception {
      sendStarted.countDown();
      assertTrue(sendGate.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS));
      sentBatchSizes.add(batch.size());
      return new SimpleSinkCommand.FlushResult(batch.size(), 0, List.of());
    }

    @Override
    protected void ensureCanWriteRecord(RecordFleakData record) {}

    @Override
    public void close() {
      stopFlushTimer();
    }
  }
}
