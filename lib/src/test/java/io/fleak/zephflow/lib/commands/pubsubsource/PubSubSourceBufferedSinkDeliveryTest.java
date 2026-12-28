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
package io.fleak.zephflow.lib.commands.pubsubsource;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.api.gax.rpc.UnaryCallable;
import com.google.cloud.pubsub.v1.stub.SubscriberStub;
import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
import com.google.pubsub.v1.AcknowledgeRequest;
import com.google.pubsub.v1.ModifyAckDeadlineRequest;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.PullRequest;
import com.google.pubsub.v1.PullResponse;
import com.google.pubsub.v1.ReceivedMessage;
import io.fleak.zephflow.lib.commands.sink.BufferingSink;
import io.fleak.zephflow.lib.commands.source.SimpleSourceCommand;
import io.fleak.zephflow.lib.commands.source.SourceLoopHarness;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The Pub/Sub source acknowledges a message only once a sink that batches records in memory has
 * written the batch holding it, so a message whose write is not confirmed is delivered again.
 */
class PubSubSourceBufferedSinkDeliveryTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(10);
  private static final String SUBSCRIPTION_PATH = "projects/p/subscriptions/s";

  private final List<String> acknowledged = new CopyOnWriteArrayList<>();
  private final AtomicInteger pulls = new AtomicInteger();
  private final BufferingSink sink = new BufferingSink();
  private SimpleSourceCommand<PubSubReceivedMessage> source;
  private Thread loop;

  @BeforeEach
  @SuppressWarnings("unchecked")
  void startSource() {
    SubscriberStub stub = mock(SubscriberStub.class);
    UnaryCallable<PullRequest, PullResponse> pullCallable = mock(UnaryCallable.class);
    UnaryCallable<AcknowledgeRequest, Empty> acknowledgeCallable = mock(UnaryCallable.class);
    UnaryCallable<ModifyAckDeadlineRequest, Empty> modifyAckDeadlineCallable =
        mock(UnaryCallable.class);
    when(stub.pullCallable()).thenReturn(pullCallable);
    when(stub.acknowledgeCallable()).thenReturn(acknowledgeCallable);
    when(stub.modifyAckDeadlineCallable()).thenReturn(modifyAckDeadlineCallable);
    when(pullCallable.call(any(PullRequest.class)))
        .thenAnswer(
            call ->
                pulls.getAndIncrement() == 0
                    ? pulled("a1", "a2", "a3")
                    : PullResponse.getDefaultInstance());
    when(acknowledgeCallable.call(any(AcknowledgeRequest.class)))
        .thenAnswer(
            call -> {
              acknowledged.addAll(call.<AcknowledgeRequest>getArgument(0).getAckIdsList());
              return Empty.getDefaultInstance();
            });
    source =
        SourceLoopHarness.source(
            new PubSubSourceFetcher(stub, SUBSCRIPTION_PATH, 10, true, 60),
            SourceLoopHarness.oneEventPerRecord(),
            null);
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
  void messagesTheSinkStillHoldsAreNotAcknowledged() throws Exception {
    awaitTrue(() -> sink.acceptedBatches() == 3);
    int pullsAfterHandling = pulls.get();
    awaitTrue(() -> pulls.get() >= pullsAfterHandling + 2);

    assertEquals(List.of(), acknowledged);
  }

  @Test
  void messagesAreAcknowledgedOnceTheSinkHasWrittenTheirBatch() throws Exception {
    awaitTrue(() -> sink.acceptedBatches() == 3);

    sink.writeHeldRecords();

    awaitTrue(() -> acknowledged.size() == 3);
    assertEquals(List.of("a1", "a2", "a3"), acknowledged);
  }

  @Test
  void messagesTheSinkIsStillWritingWhenTheSourceStopsStayUnacknowledged() throws Exception {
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
    assertEquals(List.of(), acknowledged);
  }

  @Test
  void pausingWritesTheHeldBatchAndAcknowledgesItsMessagesFirst() throws Exception {
    awaitTrue(() -> sink.acceptedBatches() == 3);

    source.requestPause();
    awaitTrue(source::isPaused);

    assertEquals(List.of(3), sink.writtenBatchSizes());
    assertEquals(List.of("a1", "a2", "a3"), acknowledged);
  }

  private static PullResponse pulled(String... ackIds) {
    PullResponse.Builder response = PullResponse.newBuilder();
    for (String ackId : ackIds) {
      response.addReceivedMessages(
          ReceivedMessage.newBuilder()
              .setAckId(ackId)
              .setMessage(
                  PubsubMessage.newBuilder()
                      .setMessageId(ackId)
                      .setData(ByteString.copyFromUtf8("{}"))
                      .build())
              .build());
    }
    return response.build();
  }

  private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TIMEOUT.toNanos();
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out");
      Thread.sleep(10);
    }
  }
}
