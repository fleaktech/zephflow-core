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
package io.fleak.zephflow.lib.commands.s3realtimesource;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.BufferingSink;
import io.fleak.zephflow.lib.commands.source.BatchEmittingConverter;
import io.fleak.zephflow.lib.commands.source.SimpleSourceCommand;
import io.fleak.zephflow.lib.commands.source.SourceExecutionContext;
import io.fleak.zephflow.lib.commands.source.SourceLoopHarness;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;

/**
 * The S3 realtime source deletes an event notification only once a sink that batches records in
 * memory has written the batch holding the records of its objects, so a notification whose records
 * the sink still holds stays on the queue.
 */
class S3RealtimeSourceBufferedSinkDeliveryTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(10);
  private static final String QUEUE_URL =
      "https://sqs.us-east-1.amazonaws.com/123456789012/s3-events";

  private final List<String> deleted = new CopyOnWriteArrayList<>();
  private final AtomicInteger receives = new AtomicInteger();
  private final BufferingSink sink = new BufferingSink();
  private final Queue<String> confirmedReceiptHandles = new ConcurrentLinkedQueue<>();
  private SimpleSourceCommand<S3EventMessage> source;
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
    S3RealtimeSourceFetcher fetcher =
        new S3RealtimeSourceFetcher(
            sqsClient,
            new S3RegionalClientProvider(region -> mock(S3Client.class)),
            List.of(),
            QUEUE_URL,
            10,
            0,
            30,
            3,
            null,
            "source",
            mock(FleakCounter.class),
            confirmedReceiptHandles);
    source = SourceLoopHarness.source(fetcher, new OneRecordPerNotification(), null);
    loop = new Thread(() -> source.execute("user", sink));
    loop.start();
  }

  @AfterEach
  void stopSource() throws InterruptedException {
    sink.releaseWrites();
    source.requestStop();
    loop.join(TIMEOUT.toMillis());
    sink.close();
  }

  @Test
  void notificationsWhoseRecordsTheSinkStillHoldsAreNotDeleted() throws Exception {
    awaitTrue(() -> sink.acceptedBatches() == 3);
    int receivesAfterHandling = receives.get();
    awaitTrue(() -> receives.get() >= receivesAfterHandling + 2);

    assertEquals(List.of(), deleted);
  }

  @Test
  void notificationsAreDeletedOnceTheSinkHasWrittenTheirRecords() throws Exception {
    awaitTrue(() -> sink.acceptedBatches() == 3);

    sink.writeHeldRecords();

    awaitTrue(() -> deleted.size() == 3);
    assertEquals(List.of("r1", "r2", "r3"), deleted);
  }

  @Test
  void notificationsWhoseRecordsTheSinkIsStillWritingWhenTheSourceStopsStayOnTheQueue()
      throws Exception {
    awaitTrue(() -> sink.acceptedBatches() == 3);
    sink.blockWrites();
    CompletableFuture<Void> write = CompletableFuture.runAsync(sink::writeHeldRecords);
    assertTrue(sink.awaitWriteStarted());

    sink.giveUpWritesAfter(Duration.ofSeconds(1));
    source.requestStop();
    loop.join(TIMEOUT.toMillis());
    sink.releaseWrites();
    write.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);

    assertFalse(loop.isAlive());
    assertEquals(List.of(), deleted);
  }

  @Test
  void pausingWritesTheHeldBatchAndDeletesItsNotificationsFirst() throws Exception {
    awaitTrue(() -> sink.acceptedBatches() == 3);

    source.requestPause();
    awaitTrue(source::isPaused);

    assertEquals(List.of(3), sink.writtenBatchSizes());
    assertEquals(List.of("r1", "r2", "r3"), deleted);
  }

  /** Emits one record per notification and acknowledges it as the S3 realtime converter does. */
  private final class OneRecordPerNotification implements BatchEmittingConverter<S3EventMessage> {
    @Override
    public void emit(S3EventMessage message, SourceExecutionContext<?> context, Emitter emitter) {
      emitter.accept(List.of((RecordFleakData) FleakData.wrap(Map.of("key", message.messageId()))));
    }

    @Override
    public void acknowledge(S3EventMessage message) {
      confirmedReceiptHandles.add(message.receiptHandle());
    }
  }

  private static ReceiveMessageResponse received(String... receiptHandles) {
    List<Message> messages = new ArrayList<>();
    for (String handle : receiptHandles) {
      messages.add(
          Message.builder()
              .messageId(handle)
              .receiptHandle(handle)
              .body(
                  "{\"Records\":[{\"eventName\":\"ObjectCreated:Put\",\"awsRegion\":\"us-east-1\","
                      + "\"s3\":{\"bucket\":{\"name\":\"bucket\"},\"object\":{\"key\":\""
                      + handle
                      + "\"}}}]}")
              .build());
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
}
