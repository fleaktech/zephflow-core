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
package io.fleak.zephflow.lib.commands.activemqsource;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.lib.commands.sink.BufferingSink;
import io.fleak.zephflow.lib.commands.source.BatchCommitStrategy;
import io.fleak.zephflow.lib.commands.source.SimpleSourceCommand;
import io.fleak.zephflow.lib.commands.source.SourceLoopHarness;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import jakarta.jms.Connection;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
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
 * The ActiveMQ source acknowledges a message only once a sink that batches records in memory has
 * written the batch holding it, so a message whose write is not confirmed is delivered again.
 */
class ActiveMqSourceBufferedSinkDeliveryTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(10);
  private static final long RECEIVE_TIMEOUT_MS = 10;

  private final List<String> acknowledged = new CopyOnWriteArrayList<>();
  private final AtomicInteger receives = new AtomicInteger();
  private final BufferingSink sink = new BufferingSink();
  private SimpleSourceCommand<SerializedEvent> source;
  private Thread loop;

  @BeforeEach
  void startSource() throws Exception {
    Session session = mock(Session.class);
    doAnswer(call -> acknowledged.add("session commit")).when(session).commit();
    MessageConsumer consumer = mock(MessageConsumer.class);
    TextMessage first = message("m1");
    TextMessage second = message("m2");
    TextMessage third = message("m3");
    when(consumer.receive(RECEIVE_TIMEOUT_MS))
        .thenAnswer(call -> receives.getAndIncrement() == 0 ? first : null);
    when(consumer.receiveNoWait()).thenReturn(second, third, null);
    source =
        SourceLoopHarness.source(
            new ActiveMqSourceFetcher(
                mock(Connection.class),
                session,
                consumer,
                RECEIVE_TIMEOUT_MS,
                500,
                BatchCommitStrategy.ofBatchSize(1)),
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
    int receivesAfterHandling = receives.get();
    awaitTrue(() -> receives.get() >= receivesAfterHandling + 2);

    assertEquals(List.of(), acknowledged);
  }

  @Test
  void messagesAreAcknowledgedOnceTheSinkHasWrittenTheirBatch() throws Exception {
    awaitTrue(() -> sink.acceptedBatches() == 3);

    sink.writeHeldRecords();

    awaitTrue(() -> acknowledged.size() == 3);
    assertEquals(List.of("m1", "m2", "m3"), acknowledged);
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
    assertEquals(List.of("m1", "m2", "m3"), acknowledged);
  }

  private TextMessage message(String id) throws Exception {
    TextMessage message = mock(TextMessage.class);
    when(message.getText()).thenReturn("{}");
    doAnswer(call -> acknowledged.add(id)).when(message).acknowledge();
    return message;
  }

  private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TIMEOUT.toNanos();
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out");
      Thread.sleep(10);
    }
  }
}
