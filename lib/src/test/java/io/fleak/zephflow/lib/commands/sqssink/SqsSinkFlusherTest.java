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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.execution.EffectOutcome;
import io.fleak.zephflow.api.execution.ExecutionHooks;
import io.fleak.zephflow.api.execution.ExecutionStoppedException;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.api.structure.StringPrimitiveFleakData;
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.commands.sink.BoundedFlushException;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.*;

class SqsSinkFlusherTest {

  private static final int MEBIBYTE = 1_048_576;

  private static final String QUEUE_URL =
      "https://sqs.us-east-1.amazonaws.com/123456789012/test-queue";

  private SqsClient sqsClient;
  private SqsSinkFlusher flusher;

  @BeforeEach
  void setUp() {
    sqsClient = mock(SqsClient.class);
    flusher = new SqsSinkFlusher(sqsClient, AwsCredentialsSource.processIdentity(), QUEUE_URL);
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
    assertTrue(result.errorOutputList().stream().allMatch(ErrorOutput::destinationFailure));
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

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0, 0, List.of(ErrorOutput.undelivered(record, "SQS send failed"))),
        result);
  }

  @Test
  void flushNowThrowsWhenTheSqsCallFails() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenThrow(new RuntimeException("Connection refused"));

    DestinationFailureException failure =
        assertThrows(
            DestinationFailureException.class, () -> flusher.flushNow(prepared("a"), Map.of()));

    assertEquals(
        new Failure("SQS send failed", List.of()),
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
            "SQS send failed (InternalError)",
            List.of(new ErrorOutput(event("b"), "SQS send failed (InvalidMessageContents)"))),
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
            List.of(new ErrorOutput(event("b"), "SQS send failed (InvalidMessageContents)"))),
        result);
  }

  @Test
  void flushNowReturnsABatchSqsRejectsForItsSize() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenThrow(BatchRequestTooLongException.builder().message("batch too long").build());

    SimpleSinkCommand.FlushResult result = flusher.flushNow(prepared("a"), Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0, 0, List.of(new ErrorOutput(event("a"), "SQS send failed"))),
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

  @Test
  void flushSplitsMessagesThatTogetherExceedTheBatchLimit() {
    List<List<String>> calls = sqsEnforcesItsBatchLimits();

    SimpleSinkCommand.FlushResult result =
        flusher.flush(
            withBodies(Map.of("a", 400_000, "b", 400_000, "c", 400_000), "a", "b", "c"), Map.of());

    assertEquals(
        new Sent(
            new SimpleSinkCommand.FlushResult(3, 1_200_000, List.of()),
            List.of(List.of("0", "1"), List.of("2"))),
        new Sent(result, calls));
  }

  @Test
  void flushNowFailsOnlyAMessageOverTheLimit() {
    List<List<String>> calls = sqsEnforcesItsBatchLimits();

    SimpleSinkCommand.FlushResult result =
        flusher.flushNow(
            withBodies(Map.of("a", 10, "b", MEBIBYTE + 1, "c", MEBIBYTE), "a", "b", "c"), Map.of());

    assertEquals(
        new Sent(
            new SimpleSinkCommand.FlushResult(
                2,
                10 + MEBIBYTE,
                List.of(
                    new ErrorOutput(
                        event("b"),
                        "SQS message is 1048577 bytes, over the SQS limit of 1048576 bytes"))),
            List.of(List.of("0"), List.of("2"))),
        new Sent(result, calls));
  }

  @Test
  void flushSendsAtMostTenMessagesInOneCall() {
    List<List<String>> calls = sqsEnforcesItsBatchLimits();
    String[] values = {"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k"};

    SimpleSinkCommand.FlushResult result = flusher.flush(prepared(values), Map.of());

    assertEquals(
        new Sent(
            new SimpleSinkCommand.FlushResult(11, 11 * "{\"data\":\"a\"}".length(), List.of()),
            List.of(List.of("0", "1", "2", "3", "4", "5", "6", "7", "8", "9"), List.of("10"))),
        new Sent(result, calls));
  }

  @Test
  void flushStopsSendingOnceACallFails() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenReturn(
            SendMessageBatchResponse.builder()
                .successful(SendMessageBatchResultEntry.builder().id("0").messageId("m0").build())
                .build())
        .thenThrow(new RuntimeException("Connection refused"));

    SimpleSinkCommand.FlushResult result =
        flusher.flush(
            withBodies(Map.of("a", 600_000, "b", 600_000, "c", 600_000), "a", "b", "c"), Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            1,
            600_000,
            List.of(
                ErrorOutput.undelivered(event("b"), "SQS send failed"),
                ErrorOutput.undelivered(event("c"), "SQS send failed"))),
        result);
    verify(sqsClient, times(2)).sendMessageBatch(any(SendMessageBatchRequest.class));
  }

  @Test
  void boundedFlushSplitsMessagesThatTogetherExceedTheBatchLimit() {
    List<List<String>> calls = sqsEnforcesItsBatchLimits();

    SimpleSinkCommand.FlushResult result =
        flusher.flushBounded(
            withBodies(Map.of("a", 400_000, "b", MEBIBYTE + 1, "c", 700_000), "a", "b", "c"),
            Map.of(),
            hooks());

    assertEquals(
        new Sent(
            new SimpleSinkCommand.FlushResult(
                2,
                1_100_000,
                List.of(
                    new ErrorOutput(
                        event("b"),
                        "SQS message is 1048577 bytes, over the SQS limit of 1048576 bytes")),
                new EffectOutcome(
                    2L,
                    2L,
                    1L,
                    0L,
                    1L,
                    "sqs_send_message_batch_receipt",
                    EffectOutcome.Delivery.PARTIAL)),
            List.of(List.of("0"), List.of("2"))),
        new Sent(result, calls));
  }

  @Test
  void boundedStopBetweenCallsLeavesTheRestNotAttempted() {
    List<List<String>> calls = sqsEnforcesItsBatchLimits();
    AtomicInteger checkpoints = new AtomicInteger();
    var base = hooks();
    var stopsBeforeTheSecondCall =
        new ExecutionHooks(
            () -> {
              if (checkpoints.incrementAndGet() > 1) {
                throw new ExecutionStoppedException("cancelled");
              }
            },
            base.effects(),
            base.backgroundWork());

    var failure =
        assertThrows(
            BoundedFlushException.class,
            () ->
                flusher.flushBounded(
                    withBodies(Map.of("a", 600_000, "b", 600_000), "a", "b"),
                    Map.of(),
                    stopsBeforeTheSecondCall));

    assertEquals(
        new Sent(
            new SimpleSinkCommand.FlushResult(
                1,
                600_000,
                List.of(),
                new EffectOutcome(
                    1L,
                    1L,
                    0L,
                    0L,
                    1L,
                    "sqs_send_message_batch_receipt",
                    EffectOutcome.Delivery.PARTIAL)),
            List.of(List.of("0"))),
        new Sent(failure.result(), calls));
  }

  @Test
  void flushNowContinuesAfterABatchRejectedForItsContent() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenThrow(BatchRequestTooLongException.builder().message("batch too long").build())
        .thenReturn(
            SendMessageBatchResponse.builder()
                .successful(SendMessageBatchResultEntry.builder().id("1").messageId("m1").build())
                .build());

    SimpleSinkCommand.FlushResult result =
        flusher.flushNow(withBodies(Map.of("a", 600_000, "b", 600_000), "a", "b"), Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            1, 600_000, List.of(new ErrorOutput(event("a"), "SQS send failed"))),
        result);
  }

  @Test
  void flushNowStopsOnceSqsFailsAnEntryOnItsOwnSide() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenReturn(
            SendMessageBatchResponse.builder()
                .failed(entryFailure("0", "InternalError", false))
                .build())
        .thenReturn(
            SendMessageBatchResponse.builder()
                .successful(SendMessageBatchResultEntry.builder().id("1").messageId("m1").build())
                .build());

    DestinationFailureException failure =
        assertThrows(
            DestinationFailureException.class,
            () ->
                flusher.flushNow(
                    withBodies(Map.of("a", 600_000, "b", 600_000), "a", "b"), Map.of()));

    assertEquals(
        new Failure("SQS send failed (InternalError)", List.of()),
        new Failure(failure.getMessage(), failure.getRecordErrors()));
    verify(sqsClient, times(1)).sendMessageBatch(any(SendMessageBatchRequest.class));
  }

  @Test
  void boundedFlushContinuesAfterABatchRejectedForItsContent() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenThrow(BatchRequestTooLongException.builder().message("batch too long").build())
        .thenReturn(
            SendMessageBatchResponse.builder()
                .successful(SendMessageBatchResultEntry.builder().id("1").messageId("m1").build())
                .build());

    SimpleSinkCommand.FlushResult result =
        flusher.flushBounded(
            withBodies(Map.of("a", 600_000, "b", 600_000), "a", "b"), Map.of(), hooks());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            1,
            600_000,
            List.of(new ErrorOutput(event("a"), "SQS send failed")),
            new EffectOutcome(
                2L,
                1L,
                1L,
                0L,
                0L,
                "sqs_send_message_batch_receipt",
                EffectOutcome.Delivery.PARTIAL)),
        result);
  }

  @Test
  void boundedTransportFailureLeavesItsBatchUnknownAndLaterBatchesNotAttempted() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenReturn(
            SendMessageBatchResponse.builder()
                .successful(SendMessageBatchResultEntry.builder().id("0").messageId("m0").build())
                .build())
        .thenThrow(new RuntimeException("response lost"));

    SimpleSinkCommand.FlushResult result =
        flusher.flushBounded(
            withBodies(Map.of("a", 600_000, "b", 600_000, "c", 600_000), "a", "b", "c"),
            Map.of(),
            hooks());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            1,
            600_000,
            List.of(
                new ErrorOutput(event("b"), "SQS send failed"),
                new ErrorOutput(event("c"), "SQS send failed")),
            new EffectOutcome(
                2L,
                1L,
                0L,
                1L,
                1L,
                "sqs_send_message_batch_receipt",
                EffectOutcome.Delivery.PARTIAL)),
        result);
    verify(sqsClient, times(2)).sendMessageBatch(any(SendMessageBatchRequest.class));
  }

  private record Sent(SimpleSinkCommand.FlushResult result, List<List<String>> callEntryIds) {}

  /** Answers like SQS: refuses more than ten entries or 1 MiB in one call, takes the rest. */
  private List<List<String>> sqsEnforcesItsBatchLimits() {
    List<List<String>> calls = new ArrayList<>();
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenAnswer(
            invocation -> {
              SendMessageBatchRequest request = invocation.getArgument(0);
              calls.add(request.entries().stream().map(SendMessageBatchRequestEntry::id).toList());
              if (request.entries().size() > 10) {
                throw TooManyEntriesInBatchRequestException.builder()
                    .message("too many entries")
                    .build();
              }
              long bytes =
                  request.entries().stream()
                      .mapToLong(entry -> entry.messageBody().getBytes(UTF_8).length)
                      .sum();
              if (bytes > MEBIBYTE) {
                throw BatchRequestTooLongException.builder().message("batch too long").build();
              }
              return SendMessageBatchResponse.builder()
                  .successful(
                      request.entries().stream()
                          .map(
                              entry ->
                                  SendMessageBatchResultEntry.builder()
                                      .id(entry.id())
                                      .messageId("m" + entry.id())
                                      .build())
                          .toList())
                  .build();
            });
    return calls;
  }

  /** Bodies of two-byte characters, so a limit counted in characters would let them through. */
  private static SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> withBodies(
      Map<String, Integer> bodyBytes, String... values) {
    SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    for (String value : values) {
      int bytes = bodyBytes.get(value);
      String body = "\u00e9".repeat(bytes / 2) + "a".repeat(bytes % 2);
      events.add(event(value), new SqsOutboundMessage(body, null, null));
    }
    return events;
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

  private static SqsException sqsAccessDenied() {
    String detail =
        "User: arn:aws:iam::123456789012:user/collector is not authorized to perform:"
            + " sqs:sendmessage on resource: arn:aws:sqs:us-east-1:123456789012:collector-queue";
    return (SqsException)
        SqsException.builder()
            .message(detail)
            .statusCode(403)
            .awsErrorDetails(
                AwsErrorDetails.builder().errorCode("AccessDenied").errorMessage(detail).build())
            .build();
  }

  @Test
  void flushNowNamesTheAwsErrorCodeAndStatusInsteadOfTheSqsMessage() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenThrow(sqsAccessDenied());

    DestinationFailureException failure =
        assertThrows(
            DestinationFailureException.class, () -> flusher.flushNow(prepared("a"), Map.of()));

    assertEquals(
        new Failure("SQS send failed (AccessDenied, HTTP 403)", List.of()),
        new Failure(failure.getMessage(), failure.getRecordErrors()));
  }

  @Test
  void flushReportsTheEntryErrorCodeInsteadOfTheSqsMessage() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenReturn(
            SendMessageBatchResponse.builder()
                .failed(
                    BatchResultErrorEntry.builder()
                        .id("0")
                        .code("InternalError")
                        .message(
                            "Internal error at sqs.collector.internal.example for queue"
                                + " 123456789012/collector-queue")
                        .senderFault(false)
                        .build())
                .build());

    SimpleSinkCommand.FlushResult result = flusher.flush(prepared("a"), Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0, 0, List.of(ErrorOutput.undelivered(event("a"), "SQS send failed (InternalError)"))),
        result);
  }

  @Test
  void boundedFlushNamesNoHostWhenSqsCannotBeReached() {
    when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
        .thenThrow(
            SdkClientException.create(
                "Unable to execute HTTP request: Connect to sqs.collector.internal.example:443"
                    + " [sqs.collector.internal.example/203.0.113.8] failed"));

    SimpleSinkCommand.FlushResult result = flusher.flushBounded(prepared("a"), Map.of(), hooks());

    assertEquals(List.of(new ErrorOutput(event("a"), "SQS send failed")), result.errorOutputList());
  }
}
