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
package io.fleak.zephflow.lib.commands.sqssink;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.execution.EffectOutcome;
import io.fleak.zephflow.api.execution.ExecutionHooks;
import io.fleak.zephflow.api.execution.ExecutionStoppedException;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.api.structure.StringPrimitiveFleakData;
import io.fleak.zephflow.lib.commands.sink.BoundedFlushException;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.*;

class SqsSinkFlusherTest {

  private static final String QUEUE_URL =
      "https://sqs.us-east-1.amazonaws.com/123456789012/test-queue";

  private SqsClient sqsClient;
  private SqsSinkFlusher flusher;

  @BeforeEach
  void setUp() {
    sqsClient = mock(SqsClient.class);
    flusher = new SqsSinkFlusher(sqsClient, QUEUE_URL);
  }

  @Test
  void testSuccessfulFlush() throws Exception {
    SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> preparedInputEvents =
        new SimpleSinkCommand.PreparedInputEvents<>();

    RecordFleakData record1 =
        new RecordFleakData(Map.of("data", new StringPrimitiveFleakData("value1")));
    RecordFleakData record2 =
        new RecordFleakData(Map.of("data", new StringPrimitiveFleakData("value2")));

    preparedInputEvents.add(record1, new SqsOutboundMessage("{\"data\":\"value1\"}", null, null));
    preparedInputEvents.add(record2, new SqsOutboundMessage("{\"data\":\"value2\"}", null, null));

    SendMessageBatchResponse response =
        SendMessageBatchResponse.builder()
            .successful(
                SendMessageBatchResultEntry.builder().id("0").messageId("m1").build(),
                SendMessageBatchResultEntry.builder().id("1").messageId("m2").build())
            .failed(List.of())
            .build();

    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class))).thenReturn(response);

    SimpleSinkCommand.FlushResult result = flusher.flush(preparedInputEvents, Map.of());

    assertEquals(2, result.successCount());
    assertTrue(result.errorOutputList().isEmpty());
    assertTrue(result.flushedDataSize() > 0);

    verify(sqsClient)
        .sendMessageBatch(
            argThat(
                (SendMessageBatchRequest req) -> {
                  assertEquals(QUEUE_URL, req.queueUrl());
                  assertEquals(2, req.entries().size());
                  assertEquals("{\"data\":\"value1\"}", req.entries().get(0).messageBody());
                  assertEquals("{\"data\":\"value2\"}", req.entries().get(1).messageBody());
                  return true;
                }));
  }

  @Test
  void testFlushWithFifoAttributes() throws Exception {
    SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> preparedInputEvents =
        new SimpleSinkCommand.PreparedInputEvents<>();

    RecordFleakData record =
        new RecordFleakData(Map.of("data", new StringPrimitiveFleakData("value1")));
    preparedInputEvents.add(
        record, new SqsOutboundMessage("{\"data\":\"value1\"}", "group-1", "dedup-1"));

    SendMessageBatchResponse response =
        SendMessageBatchResponse.builder()
            .successful(SendMessageBatchResultEntry.builder().id("0").messageId("m1").build())
            .failed(List.of())
            .build();

    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class))).thenReturn(response);

    SimpleSinkCommand.FlushResult result = flusher.flush(preparedInputEvents, Map.of());

    assertEquals(1, result.successCount());

    verify(sqsClient)
        .sendMessageBatch(
            argThat(
                (SendMessageBatchRequest req) -> {
                  SendMessageBatchRequestEntry entry = req.entries().get(0);
                  assertEquals("group-1", entry.messageGroupId());
                  assertEquals("dedup-1", entry.messageDeduplicationId());
                  return true;
                }));
  }

  @Test
  void testPartialFailure() throws Exception {
    SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> preparedInputEvents =
        new SimpleSinkCommand.PreparedInputEvents<>();

    RecordFleakData record1 =
        new RecordFleakData(Map.of("data", new StringPrimitiveFleakData("value1")));
    RecordFleakData record2 =
        new RecordFleakData(Map.of("data", new StringPrimitiveFleakData("value2")));

    preparedInputEvents.add(record1, new SqsOutboundMessage("{\"data\":\"value1\"}", null, null));
    preparedInputEvents.add(record2, new SqsOutboundMessage("{\"data\":\"value2\"}", null, null));

    SendMessageBatchResponse response =
        SendMessageBatchResponse.builder()
            .successful(SendMessageBatchResultEntry.builder().id("0").messageId("m1").build())
            .failed(
                BatchResultErrorEntry.builder()
                    .id("1")
                    .code("InternalError")
                    .message("Internal error occurred")
                    .build())
            .build();

    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class))).thenReturn(response);

    SimpleSinkCommand.FlushResult result = flusher.flush(preparedInputEvents, Map.of());

    assertEquals(1, result.successCount());
    assertEquals(1, result.errorOutputList().size());
    assertTrue(result.errorOutputList().get(0).errorMessage().contains("InternalError"));
  }

  @Test
  void testEmptyBatch() throws Exception {
    SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> preparedInputEvents =
        new SimpleSinkCommand.PreparedInputEvents<>();

    SimpleSinkCommand.FlushResult result = flusher.flush(preparedInputEvents, Map.of());

    assertEquals(0, result.successCount());
    assertTrue(result.errorOutputList().isEmpty());
    verify(sqsClient, never()).sendMessageBatch(any(SendMessageBatchRequest.class));
  }

  @Test
  void testSqsClientException() throws Exception {
    SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> preparedInputEvents =
        new SimpleSinkCommand.PreparedInputEvents<>();

    RecordFleakData record =
        new RecordFleakData(Map.of("data", new StringPrimitiveFleakData("value1")));
    preparedInputEvents.add(record, new SqsOutboundMessage("{\"data\":\"value1\"}", null, null));

    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenThrow(new RuntimeException("Connection timeout"));

    SimpleSinkCommand.FlushResult result = flusher.flush(preparedInputEvents, Map.of());

    assertEquals(0, result.successCount());
    assertEquals(1, result.errorOutputList().size());
    assertTrue(result.errorOutputList().get(0).errorMessage().contains("SQS client error"));
  }

  @Test
  void flushNowThrowsWhenTheSqsCallFails() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenThrow(new RuntimeException("Connection refused"));

    DestinationFailureException failure =
        assertThrows(
            DestinationFailureException.class, () -> flusher.flushNow(prepared("a"), Map.of()));

    assertEquals(
        new Failure("Connection refused", List.of()),
        new Failure(failure.getMessage(), failure.getRecordErrors()));
  }

  @Test
  void flushNowThrowsWhenSqsFailsAnEntryOnItsOwnSide() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenReturn(
            SendMessageBatchResponse.builder()
                .successful(SendMessageBatchResultEntry.builder().id("2").messageId("m2").build())
                .failed(
                    entryFailure("0", "InternalError", false),
                    entryFailure("1", "InvalidMessageContents", true))
                .build());

    DestinationFailureException failure =
        assertThrows(
            DestinationFailureException.class,
            () -> flusher.flushNow(prepared("a", "b", "c"), Map.of()));

    assertEquals(
        new Failure(
            "SQS batch send failed: InternalError - failed",
            List.of(
                new ErrorOutput(
                    event("b"), "SQS batch send failed: InvalidMessageContents - failed"))),
        new Failure(failure.getMessage(), failure.getRecordErrors()));
  }

  @Test
  void flushNowReturnsEntriesSqsRejectedAsTheSendersFault() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenReturn(
            SendMessageBatchResponse.builder()
                .successful(SendMessageBatchResultEntry.builder().id("0").messageId("m0").build())
                .failed(entryFailure("1", "InvalidMessageContents", true))
                .build());

    SimpleSinkCommand.FlushResult result = flusher.flushNow(prepared("a", "b"), Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            1,
            "{\"data\":\"a\"}".length(),
            List.of(
                new ErrorOutput(
                    event("b"), "SQS batch send failed: InvalidMessageContents - failed"))),
        result);
  }

  @Test
  void flushNowReturnsABatchSqsRejectsForItsSize() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenThrow(BatchRequestTooLongException.builder().message("batch too long").build());

    SimpleSinkCommand.FlushResult result = flusher.flushNow(prepared("a"), Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0, 0, List.of(new ErrorOutput(event("a"), "SQS client error: batch too long"))),
        result);
  }

  @Test
  void aMessageThatFailsPreparationIsReportedOnceWhenTheCallFails() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenThrow(new RuntimeException("Connection refused"));
    SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> events = prepared("a");
    events.add(event("b"), new SqsOutboundMessage(null, null, null));

    SimpleSinkCommand.FlushResult result = flusher.flush(events, Map.of());

    assertEquals(
        List.of(event("b"), event("a")),
        result.errorOutputList().stream().map(ErrorOutput::inputEvent).toList());
  }

  private static SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> prepared(
      String... values) {
    SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    for (String value : values) {
      events.add(event(value), new SqsOutboundMessage("{\"data\":\"" + value + "\"}", null, null));
    }
    return events;
  }

  private static BatchResultErrorEntry entryFailure(String id, String code, boolean senderFault) {
    return BatchResultErrorEntry.builder()
        .id(id)
        .code(code)
        .message("failed")
        .senderFault(senderFault)
        .build();
  }

  private record Failure(String message, List<ErrorOutput> recordErrors) {}

  private static RecordFleakData event(String value) {
    return new RecordFleakData(Map.of("data", new StringPrimitiveFleakData(value)));
  }

  private static ExecutionHooks hooks() {
    return new ExecutionHooks(
        () -> {},
        new ExecutionHooks.Effects() {
          public long started() {
            return 1;
          }

          public void finished(long effectId, EffectOutcome outcome) {}
        },
        Runnable::run);
  }

  @Test
  void boundedReceiptsKeepExplicitRejectionsAndOriginalIdsAfterPreparationFailure() {
    var events = new SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage>();
    var malformed = event("bad");
    var accepted = event("accepted");
    var rejected = event("rejected");
    events.add(malformed, new SqsOutboundMessage(null, null, null));
    events.add(accepted, new SqsOutboundMessage("one", null, null));
    events.add(rejected, new SqsOutboundMessage("two", null, null));
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenReturn(
            SendMessageBatchResponse.builder()
                .successful(
                    SendMessageBatchResultEntry.builder().id("1").messageId("accepted-id").build())
                .failed(
                    BatchResultErrorEntry.builder()
                        .id("2")
                        .code("Rejected")
                        .message("rejected")
                        .build())
                .build());
    var result = flusher.flushBounded(events, Map.of(), hooks());
    assertEquals(1, result.successCount());
    assertEquals(3, result.flushedDataSize());
    assertEquals(2L, result.effectOutcome().attemptedCount());
    assertEquals(1L, result.effectOutcome().acknowledgedCount());
    assertEquals(2L, result.effectOutcome().definiteFailureCount());
    assertEquals(0L, result.effectOutcome().unknownCount());
    assertEquals(1L, result.effectOutcome().notAttemptedCount());
    assertEquals(EffectOutcome.Delivery.PARTIAL, result.effectOutcome().delivery());
    assertEquals(malformed, result.errorOutputList().get(0).inputEvent());
    assertEquals(rejected, result.errorOutputList().get(1).inputEvent());
    verify(sqsClient)
        .sendMessageBatch(
            argThat(
                (SendMessageBatchRequest request) ->
                    request.entries().stream()
                        .map(SendMessageBatchRequestEntry::id)
                        .toList()
                        .equals(List.of("1", "2"))));
  }

  @Test
  void boundedTransportAndMissingReceiptsStayUnknownWhileKnownReceiptsRemain() {
    var events = new SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage>();
    events.add(event("a"), new SqsOutboundMessage("a", null, null));
    events.add(event("b"), new SqsOutboundMessage("b", null, null));
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenReturn(
            SendMessageBatchResponse.builder()
                .successful(SendMessageBatchResultEntry.builder().id("0").build())
                .build())
        .thenThrow(new RuntimeException("response lost"));
    var incomplete = flusher.flushBounded(events, Map.of(), hooks());
    assertEquals(1L, incomplete.effectOutcome().acknowledgedCount());
    assertEquals(1L, incomplete.effectOutcome().unknownCount());
    var transport = flusher.flushBounded(events, Map.of(), hooks());
    assertEquals(0L, transport.effectOutcome().definiteFailureCount());
    assertEquals(2L, transport.effectOutcome().unknownCount());
    assertEquals(EffectOutcome.Delivery.UNKNOWN, transport.effectOutcome().delivery());
  }

  @Test
  void boundedStopBeforeRequestRetainsNotAttemptedReceiptAndDoesNotCallClient() {
    var events = new SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage>();
    events.add(event("a"), new SqsOutboundMessage("a", null, null));
    var base = hooks();
    var stopped =
        new ExecutionHooks(
            () -> {
              throw new ExecutionStoppedException("cancelled");
            },
            base.effects(),
            base.backgroundWork());
    var failure =
        assertThrows(
            BoundedFlushException.class, () -> flusher.flushBounded(events, Map.of(), stopped));
    assertEquals(1L, failure.result().effectOutcome().notAttemptedCount());
    assertEquals(0L, failure.result().effectOutcome().unknownCount());
    verifyNoInteractions(sqsClient);
  }
}
