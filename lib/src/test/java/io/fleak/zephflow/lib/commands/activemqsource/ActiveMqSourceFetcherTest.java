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
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.commands.source.BatchCommitStrategy;
import io.fleak.zephflow.lib.commands.source.Fetcher;
import io.fleak.zephflow.lib.commands.source.MessageDecodingConverter;
import io.fleak.zephflow.lib.commands.source.NoCommitStrategy;
import io.fleak.zephflow.lib.commands.source.PerRecordCommitStrategy;
import io.fleak.zephflow.lib.commands.source.SourceExecutionContext;
import io.fleak.zephflow.lib.commands.source.SourceLoopHarness;
import io.fleak.zephflow.lib.commands.source.SourceLoopHarness.ProcessKilled;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import jakarta.jms.*;
import java.io.IOException;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ActiveMqSourceFetcherTest {

  @Test
  void testFetch_withNoMessages() throws Exception {
    MessageConsumer mockConsumer = mock(MessageConsumer.class);
    Session mockSession = mock(Session.class);
    Connection mockConnection = mock(Connection.class);

    when(mockConsumer.receive(1000L)).thenReturn(null);

    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mockConnection, mockSession, mockConsumer, 1000L, 500, BatchCommitStrategy.forKafka());

    var result = fetcher.fetch();

    assertNotNull(result);
    assertTrue(result.isEmpty());
  }

  @Test
  void testFetch_withTextMessage() throws Exception {
    MessageConsumer mockConsumer = mock(MessageConsumer.class);
    Session mockSession = mock(Session.class);
    Connection mockConnection = mock(Connection.class);

    TextMessage mockMessage = mock(TextMessage.class);
    when(mockMessage.getText()).thenReturn("{\"id\":1,\"value\":\"test\"}");

    when(mockConsumer.receive(1000L)).thenReturn(mockMessage);
    when(mockConsumer.receiveNoWait()).thenReturn(null);

    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mockConnection, mockSession, mockConsumer, 1000L, 500, BatchCommitStrategy.forKafka());

    var fetchedData = fetcher.fetch();

    assertEquals(1, fetchedData.size());
    assertNull(fetchedData.getFirst().key());
    assertNotNull(fetchedData.getFirst().value());

    MessageDecodingConverter converter =
        new MessageDecodingConverter(
            ActiveMqSourceCommand.decodingConfig(
                ActiveMqSourceDto.Config.builder()
                    .decoding(Decodings.uncompressed(Decodings.JSON_OBJECT))
                    .build()),
            MessageDecodingConverter.Unit.MESSAGE);

    SourceExecutionContext<SerializedEvent> mockContext = mock();
    when(mockContext.dataSizeCounter()).thenReturn(mock());
    when(mockContext.inputEventCounter()).thenReturn(mock());
    when(mockContext.deserializeFailureCounter()).thenReturn(mock());

    var converted =
        fetchedData.stream()
            .flatMap(x -> converter.convert(x, mockContext).transformedData().stream())
            .toList();

    assertEquals(1, converted.size());
    Map<String, Object> expected = Map.of("id", 1L, "value", "test");
    assertEquals(FleakData.wrap(expected), converted.getFirst());
  }

  @Test
  void testFetch_withBytesMessage() throws Exception {
    MessageConsumer mockConsumer = mock(MessageConsumer.class);
    Session mockSession = mock(Session.class);
    Connection mockConnection = mock(Connection.class);

    byte[] payload = "{\"id\":2}".getBytes();
    BytesMessage mockMessage = mock(BytesMessage.class);
    when(mockMessage.getBodyLength()).thenReturn((long) payload.length);
    doAnswer(
            inv -> {
              byte[] buf = inv.getArgument(0);
              System.arraycopy(payload, 0, buf, 0, payload.length);
              return payload.length;
            })
        .when(mockMessage)
        .readBytes(any(byte[].class));

    when(mockConsumer.receive(1000L)).thenReturn(mockMessage);
    when(mockConsumer.receiveNoWait()).thenReturn(null);

    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mockConnection, mockSession, mockConsumer, 1000L, 500, BatchCommitStrategy.forKafka());

    var fetchedData = fetcher.fetch();

    assertEquals(1, fetchedData.size());
    assertArrayEquals(payload, fetchedData.getFirst().value());
  }

  @Test
  void testFetch_stopsAtMaxBatchSize() throws Exception {
    MessageConsumer mockConsumer = mock(MessageConsumer.class);
    Session mockSession = mock(Session.class);
    Connection mockConnection = mock(Connection.class);

    TextMessage mockMessage = mock(TextMessage.class);
    when(mockMessage.getText()).thenReturn("{\"id\":1}");

    when(mockConsumer.receive(1000L)).thenReturn(mockMessage);
    when(mockConsumer.receiveNoWait()).thenReturn(mockMessage);

    int maxBatch = 3;
    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mockConnection,
            mockSession,
            mockConsumer,
            1000L,
            maxBatch,
            BatchCommitStrategy.forKafka());

    var result = fetcher.fetch();

    assertEquals(maxBatch, result.size());
  }

  @Test
  void testFetch_unsupportedMessageType() throws Exception {
    MessageConsumer mockConsumer = mock(MessageConsumer.class);
    Session mockSession = mock(Session.class);
    Connection mockConnection = mock(Connection.class);

    MapMessage mockMessage = mock(MapMessage.class);
    when(mockConsumer.receive(1000L)).thenReturn(mockMessage);

    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mockConnection, mockSession, mockConsumer, 1000L, 500, BatchCommitStrategy.forKafka());

    var result = fetcher.fetch();

    // Unsupported message type is caught by the JMSException handler, returns empty
    assertTrue(result.isEmpty());
  }

  @Test
  void testFetch_exceptionMidBatch_returnsPartialResults() throws Exception {
    MessageConsumer mockConsumer = mock(MessageConsumer.class);
    Session mockSession = mock(Session.class);
    Connection mockConnection = mock(Connection.class);

    TextMessage goodMessage = mock(TextMessage.class);
    when(goodMessage.getText()).thenReturn("{\"id\":1}");

    when(mockConsumer.receive(1000L)).thenReturn(goodMessage);
    when(mockConsumer.receiveNoWait())
        .thenReturn(goodMessage)
        .thenThrow(new JMSException("connection lost"));

    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mockConnection, mockSession, mockConsumer, 1000L, 500, BatchCommitStrategy.forKafka());

    var result = fetcher.fetch();

    // Should have the 2 messages received before the exception
    assertEquals(2, result.size());
  }

  @Test
  void testClose_continuesClosingWhenOneResourceThrows() throws Exception {
    Session mockSession = mock(Session.class);
    Connection mockConnection = mock(Connection.class);
    MessageConsumer mockConsumer = mock(MessageConsumer.class);

    doThrow(new RuntimeException("consumer close failed")).when(mockConsumer).close();

    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mockConnection, mockSession, mockConsumer, 1000L, 500, BatchCommitStrategy.forKafka());

    fetcher.close();

    // All resources should still have close() called despite consumer throwing
    verify(mockConsumer).close();
    verify(mockSession).close();
    verify(mockConnection).close();
  }

  @Test
  void testClose_closesAllResources() throws Exception {
    Session mockSession = mock(Session.class);
    Connection mockConnection = mock(Connection.class);
    MessageConsumer mockConsumer = mock(MessageConsumer.class);

    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mockConnection, mockSession, mockConsumer, 1000L, 500, BatchCommitStrategy.forKafka());

    fetcher.close();

    verify(mockConsumer).close();
    verify(mockSession).close();
    verify(mockConnection).close();
  }

  @Test
  void aPositionAcknowledgesOnlyTheMessagesHandledSinceThePreviousOne() throws Exception {
    MessageConsumer consumer = mock(MessageConsumer.class);
    TextMessage first = textMessage();
    TextMessage second = textMessage();
    TextMessage third = textMessage();
    when(consumer.receive(1000L)).thenReturn(first);
    when(consumer.receiveNoWait()).thenReturn(second, third, null);
    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mock(Connection.class),
            mock(Session.class),
            consumer,
            1000L,
            500,
            BatchCommitStrategy.ofBatchSize(1));
    Fetcher.PositionCommitter committer = (Fetcher.PositionCommitter) fetcher.committer();

    assertEquals(3, fetcher.fetch().size());
    Fetcher.Position throughFirst = committer.positionThrough(1);
    Fetcher.Position throughThird = committer.positionThrough(3);
    verify(first, never()).acknowledge();

    throughFirst.commit();
    verify(first).acknowledge();
    verify(second, never()).acknowledge();

    throughThird.commit();
    verify(second).acknowledge();
    verify(third).acknowledge();
  }

  @Test
  void commitAcknowledgesEveryFetchedMessage() throws Exception {
    MessageConsumer consumer = mock(MessageConsumer.class);
    TextMessage first = textMessage();
    TextMessage second = textMessage();
    when(consumer.receive(1000L)).thenReturn(first);
    when(consumer.receiveNoWait()).thenReturn(second, null);
    Session session = mock(Session.class);
    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mock(Connection.class), session, consumer, 1000L, 500, BatchCommitStrategy.forKafka());

    fetcher.fetch();
    fetcher.committer().commit();

    verify(first).acknowledge();
    verify(second).acknowledge();
    verify(session, never()).commit();
  }

  @Test
  void aFailedAcknowledgementDoesNotStopTheRestOfThePosition() throws Exception {
    MessageConsumer consumer = mock(MessageConsumer.class);
    TextMessage first = textMessage();
    TextMessage second = textMessage();
    doThrow(new JMSException("connection lost")).when(first).acknowledge();
    when(consumer.receive(1000L)).thenReturn(first);
    when(consumer.receiveNoWait()).thenReturn(second, null);
    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mock(Connection.class),
            mock(Session.class),
            consumer,
            1000L,
            500,
            BatchCommitStrategy.forKafka());
    Fetcher.PositionCommitter committer = (Fetcher.PositionCommitter) fetcher.committer();

    fetcher.fetch();
    Fetcher.Position position = committer.positionThrough(2);

    assertThrows(IOException.class, position::commit);
    verify(second).acknowledge();
  }

  @Test
  void withoutCommitsNoMessageIsKeptForAcknowledgement() throws Exception {
    MessageConsumer consumer = mock(MessageConsumer.class);
    TextMessage message = textMessage();
    when(consumer.receive(1000L)).thenReturn(message);
    when(consumer.receiveNoWait()).thenReturn(null);
    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mock(Connection.class),
            mock(Session.class),
            consumer,
            1000L,
            500,
            NoCommitStrategy.INSTANCE);

    fetcher.fetch();
    fetcher.fetch();
    fetcher.committer().commit();

    verify(message, never()).acknowledge();
  }

  @Test
  void aMessageWhoseBodyCannotBeReadIsAcknowledgedWithTheNextPosition() throws Exception {
    MessageConsumer consumer = mock(MessageConsumer.class);
    TextMessage readable = textMessage();
    MapMessage unreadable = mock(MapMessage.class);
    when(consumer.receive(1000L)).thenReturn(readable);
    when(consumer.receiveNoWait()).thenReturn(unreadable);
    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mock(Connection.class),
            mock(Session.class),
            consumer,
            1000L,
            500,
            BatchCommitStrategy.forKafka());
    Fetcher.PositionCommitter committer = (Fetcher.PositionCommitter) fetcher.committer();

    assertEquals(1, fetcher.fetch().size());
    committer.positionThrough(1).commit();

    verify(readable).acknowledge();
    verify(unreadable).acknowledge();
  }

  @Test
  void theLoopCommitsAFetchWhoseRecordsAfterASkippedCommitPointAllFail() throws Exception {
    TextMessage message = textMessage();
    ActiveMqSourceFetcher fetcher = threeMessageFetcher(message);

    SourceLoopHarness.run(
        fetcher,
        SourceLoopHarness.oneEventPerRecord(),
        SourceLoopHarness.failing(record -> record > 1),
        mock(DlqWriter.class));

    verify(message, times(3)).acknowledge();
  }

  @Test
  void theLoopAcknowledgesOnlyTheHandledMessagesOfAFetchCutShortByAKilledProcess()
      throws Exception {
    MessageConsumer consumer = mock(MessageConsumer.class);
    TextMessage first = textMessage();
    TextMessage second = textMessage();
    TextMessage third = textMessage();
    when(consumer.receive(1000L)).thenReturn(first);
    when(consumer.receiveNoWait()).thenReturn(second, third, null);
    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mock(Connection.class),
            mock(Session.class),
            consumer,
            1000L,
            500,
            BatchCommitStrategy.ofBatchSize(1));

    assertThrows(
        ProcessKilled.class,
        () ->
            SourceLoopHarness.run(
                fetcher,
                SourceLoopHarness.oneEventPerRecord(),
                SourceLoopHarness.killedAt(2),
                null));

    verify(first).acknowledge();
    verify(second, never()).acknowledge();
    verify(third, never()).acknowledge();
  }

  @Test
  void perRecordAcknowledgesEachRecordAsItIsHandled() throws Exception {
    MessageConsumer consumer = mock(MessageConsumer.class);
    TextMessage first = textMessage();
    TextMessage second = textMessage();
    when(consumer.receive(1000L)).thenReturn(first);
    when(consumer.receiveNoWait()).thenReturn(second, null);
    ActiveMqSourceFetcher fetcher =
        new ActiveMqSourceFetcher(
            mock(Connection.class),
            mock(Session.class),
            consumer,
            1000L,
            500,
            PerRecordCommitStrategy.INSTANCE);

    assertThrows(
        ProcessKilled.class,
        () ->
            SourceLoopHarness.run(
                fetcher,
                SourceLoopHarness.oneEventPerRecord(),
                SourceLoopHarness.killedAt(2),
                null));

    verify(first).acknowledge();
    verify(second, never()).acknowledge();
  }

  private static ActiveMqSourceFetcher threeMessageFetcher(TextMessage message) throws Exception {
    MessageConsumer consumer = mock(MessageConsumer.class);
    when(consumer.receive(1000L)).thenReturn(message);
    when(consumer.receiveNoWait()).thenReturn(message, message, null);
    return new ActiveMqSourceFetcher(
        mock(Connection.class),
        mock(Session.class),
        consumer,
        1000L,
        500,
        BatchCommitStrategy.ofBatchSize(1));
  }

  private static TextMessage textMessage() throws Exception {
    TextMessage message = mock(TextMessage.class);
    when(message.getText()).thenReturn("{}");
    return message;
  }
}
