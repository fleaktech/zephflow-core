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
package io.fleak.zephflow.lib.commands.kinesis;

import static org.junit.jupiter.api.Assertions.*;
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
import io.fleak.zephflow.lib.commands.sink.SinkEncoding;
import io.fleak.zephflow.lib.pathselect.PathExpression;
import io.fleak.zephflow.lib.serdes.encode.RecordEncoder;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.kinesis.model.KinesisException;
import software.amazon.awssdk.services.kinesis.model.PutRecordsRequest;
import software.amazon.awssdk.services.kinesis.model.PutRecordsResponse;
import software.amazon.awssdk.services.kinesis.model.PutRecordsResultEntry;
import software.amazon.awssdk.services.kinesis.model.ValidationException;

class KinesisFlusherTest {

  private static final String STREAM_NAME = "test-stream";
  private KinesisClient kinesisClient;
  private KinesisFlusher flusher;
  private RecordEncoder serializer;

  @BeforeEach
  void setUp() {
    kinesisClient = mock(KinesisClient.class);
    PathExpression partitionKeyPathExpression = PathExpression.fromString("$.partitionKey");

    serializer = SinkEncoding.JSON_OBJECT;

    flusher =
        new KinesisFlusher(
            kinesisClient,
            AwsCredentialsSource.processIdentity(),
            STREAM_NAME,
            partitionKeyPathExpression,
            serializer);
  }

  @Test
  void testSuccessfulFlush() throws Exception {
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents =
        new SimpleSinkCommand.PreparedInputEvents<>();

    RecordFleakData record1 =
        new RecordFleakData(
            Map.of(
                "partitionKey",
                new StringPrimitiveFleakData("key1"),
                "data",
                new StringPrimitiveFleakData("value1")));
    long record1Size = serializer.encode(record1).length;
    RecordFleakData record2 =
        new RecordFleakData(
            Map.of(
                "partitionKey",
                new StringPrimitiveFleakData("key2"),
                "data",
                new StringPrimitiveFleakData("value2")));
    long record2Size = serializer.encode(record2).length;
    preparedInputEvents.add(record1, record1);
    preparedInputEvents.add(record2, record2);

    PutRecordsResponse mockResponse =
        PutRecordsResponse.builder()
            .failedRecordCount(0)
            .records(
                PutRecordsResultEntry.builder().build(), PutRecordsResultEntry.builder().build())
            .build();

    when(kinesisClient.putRecords(any(PutRecordsRequest.class))).thenReturn(mockResponse);

    SimpleSinkCommand.FlushResult result = flusher.flush(preparedInputEvents, Map.of());

    assertEquals(2, result.successCount());
    assertTrue(result.errorOutputList().isEmpty());
    assertEquals(record1Size + record2Size, result.flushedDataSize());
    verify(kinesisClient)
        .putRecords(
            argThat(
                (PutRecordsRequest request) -> {
                  assertEquals(STREAM_NAME, request.streamName());
                  assertEquals(2, request.records().size());
                  assertEquals("key1", request.records().get(0).partitionKey());
                  assertEquals("key2", request.records().get(1).partitionKey());
                  return true;
                }));
  }

  @Test
  void testPartialFailure() {
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents =
        new SimpleSinkCommand.PreparedInputEvents<>();
    preparedInputEvents.add(
        new RecordFleakData(
            Map.of(
                "partitionKey",
                new StringPrimitiveFleakData("key1"),
                "data",
                new StringPrimitiveFleakData("value1"))),
        new RecordFleakData(
            Map.of(
                "partitionKey",
                new StringPrimitiveFleakData("key1"),
                "data",
                new StringPrimitiveFleakData("value1"))));
    preparedInputEvents.add(
        new RecordFleakData(
            Map.of(
                "partitionKey",
                new StringPrimitiveFleakData("key2"),
                "data",
                new StringPrimitiveFleakData("value2"))),
        new RecordFleakData(
            Map.of(
                "partitionKey",
                new StringPrimitiveFleakData("key2"),
                "data",
                new StringPrimitiveFleakData("value2"))));

    PutRecordsResponse mockResponse =
        PutRecordsResponse.builder()
            .failedRecordCount(1)
            .records(
                PutRecordsResultEntry.builder().build(),
                PutRecordsResultEntry.builder()
                    .errorCode("InternalFailure")
                    .errorMessage("Internal error")
                    .build())
            .build();

    when(kinesisClient.putRecords(any(PutRecordsRequest.class))).thenReturn(mockResponse);

    SimpleSinkCommand.FlushResult result = flusher.flush(preparedInputEvents, Map.of());

    assertEquals(1, result.successCount());
    assertEquals(1, result.errorOutputList().size());
    assertEquals(
        "Kinesis put failed (InternalFailure)", result.errorOutputList().get(0).errorMessage());
  }

  @Test
  void testNullResponseFromKinesisClient() {
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents =
        new SimpleSinkCommand.PreparedInputEvents<>();
    preparedInputEvents.add(
        new RecordFleakData(
            Map.of(
                "partitionKey",
                new StringPrimitiveFleakData("key1"),
                "data",
                new StringPrimitiveFleakData("value1"))),
        new RecordFleakData(
            Map.of(
                "partitionKey",
                new StringPrimitiveFleakData("key1"),
                "data",
                new StringPrimitiveFleakData("value1"))));

    when(kinesisClient.putRecords(any(PutRecordsRequest.class))).thenReturn(null);

    SimpleSinkCommand.FlushResult result = flusher.flush(preparedInputEvents, Map.of());

    assertEquals(0, result.successCount());
    assertEquals(
        List.of(
            ErrorOutput.undelivered(
                preparedInputEvents.rawAndPreparedList().get(0).getLeft(), "Kinesis put failed")),
        result.errorOutputList());

    verify(kinesisClient).putRecords(any(PutRecordsRequest.class));
  }

  @Test
  void testEmptyBatch() {
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents =
        new SimpleSinkCommand.PreparedInputEvents<>();

    SimpleSinkCommand.FlushResult result = flusher.flush(preparedInputEvents, Map.of());

    assertEquals(0, result.successCount());
    assertTrue(result.errorOutputList().isEmpty());
    verify(kinesisClient, never()).putRecords(any(PutRecordsRequest.class));
  }

  @Test
  void flushNowThrowsWhenKinesisThrottlesAnEntry() {
    when(kinesisClient.putRecords(any(PutRecordsRequest.class)))
        .thenReturn(
            PutRecordsResponse.builder()
                .failedRecordCount(1)
                .records(
                    PutRecordsResultEntry.builder().shardId("s").sequenceNumber("1").build(),
                    PutRecordsResultEntry.builder()
                        .errorCode("ProvisionedThroughputExceededException")
                        .errorMessage("Rate exceeded for shard")
                        .build())
                .build());

    DestinationFailureException failure =
        assertThrows(
            DestinationFailureException.class,
            () -> flusher.flushNow(events(event("a"), event("b")), Map.of()));

    assertEquals(
        "Kinesis put failed (ProvisionedThroughputExceededException)", failure.getMessage());
  }

  @Test
  void flushNowThrowsWhenTheKinesisCallFails() {
    when(kinesisClient.putRecords(any(PutRecordsRequest.class)))
        .thenThrow(SdkClientException.create("Unable to execute HTTP request"));

    DestinationFailureException failure =
        assertThrows(
            DestinationFailureException.class,
            () -> flusher.flushNow(events(event("a")), Map.of()));

    assertEquals("Kinesis put failed", failure.getMessage());
  }

  @Test
  void flushNowReturnsABatchKinesisRejectsAsInvalid() throws Exception {
    when(kinesisClient.putRecords(any(PutRecordsRequest.class)))
        .thenThrow(ValidationException.builder().message("record too large").build());

    SimpleSinkCommand.FlushResult result = flusher.flushNow(events(event("a")), Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0, 0, List.of(new ErrorOutput(event("a"), "Kinesis put failed"))),
        result);
  }

  @Test
  void flushNowSendsEachRecordAloneWhenKinesisRejectsTheBatchAsInvalid() throws Exception {
    long sizeOfA = serializer.encode(event("a")).length;
    when(kinesisClient.putRecords(any(PutRecordsRequest.class)))
        .thenThrow(ValidationException.builder().message("partition key too long").build())
        .thenReturn(
            PutRecordsResponse.builder()
                .records(PutRecordsResultEntry.builder().shardId("s").sequenceNumber("1").build())
                .build())
        .thenThrow(ValidationException.builder().message("partition key too long").build());

    SimpleSinkCommand.FlushResult result =
        flusher.flushNow(events(event("a"), event("b")), Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            1, sizeOfA, List.of(new ErrorOutput(event("b"), "Kinesis put failed"))),
        result);
  }

  @Test
  void flushReportsAnEntryErrorForTheRecordSentAfterOneThatFailedEncoding() throws Exception {
    RecordEncoder encoder = mock(RecordEncoder.class);
    when(encoder.encode(event("a"))).thenThrow(new IllegalArgumentException("bad data"));
    when(encoder.encode(event("b"))).thenReturn(new byte[] {1});
    when(kinesisClient.putRecords(any(PutRecordsRequest.class)))
        .thenReturn(
            PutRecordsResponse.builder()
                .failedRecordCount(1)
                .records(
                    PutRecordsResultEntry.builder()
                        .errorCode("InternalFailure")
                        .errorMessage("internal failure")
                        .build())
                .build());
    KinesisFlusher kinesis =
        new KinesisFlusher(
            kinesisClient, AwsCredentialsSource.processIdentity(), STREAM_NAME, null, encoder);

    SimpleSinkCommand.FlushResult result = kinesis.flush(events(event("a"), event("b")), Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0,
            0,
            List.of(
                new ErrorOutput(event("a"), "Failed to process record: bad data"),
                ErrorOutput.undelivered(event("b"), "Kinesis put failed (InternalFailure)"))),
        result);
  }

  private static SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events(
      RecordFleakData... records) {
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    for (RecordFleakData record : records) {
      events.add(record, record);
    }
    return events;
  }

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
  void boundedReceiptsMapSubmittedPositionsAfterSerializationFailure() throws Exception {
    var failingSerializer = mock(RecordEncoder.class);
    when(failingSerializer.encode(any()))
        .thenThrow(new IllegalArgumentException("bad data"))
        .thenReturn(new byte[] {1, 2, 3})
        .thenReturn(new byte[] {4, 5});
    var bounded =
        new KinesisFlusher(
            kinesisClient,
            AwsCredentialsSource.processIdentity(),
            STREAM_NAME,
            null,
            failingSerializer);
    var malformed = event("bad");
    var accepted = event("accepted");
    var rejected = event("rejected");
    var events = new SimpleSinkCommand.PreparedInputEvents<RecordFleakData>();
    events.add(malformed, malformed);
    events.add(accepted, accepted);
    events.add(rejected, rejected);
    when(kinesisClient.putRecords(any(PutRecordsRequest.class)))
        .thenReturn(
            PutRecordsResponse.builder()
                .failedRecordCount(1)
                .records(
                    PutRecordsResultEntry.builder()
                        .sequenceNumber("receipt")
                        .shardId("shard")
                        .build(),
                    PutRecordsResultEntry.builder()
                        .errorCode("Rejected")
                        .errorMessage("rejected")
                        .build())
                .build());
    var result = bounded.flushBounded(events, Map.of(), hooks());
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
    verify(kinesisClient)
        .putRecords(argThat((PutRecordsRequest request) -> request.records().size() == 2));
  }

  @Test
  void boundedTransportAndMissingReceiptsStayUnknownWhileKnownReceiptsRemain() {
    var events = new SimpleSinkCommand.PreparedInputEvents<RecordFleakData>();
    events.add(event("a"), event("a"));
    events.add(event("b"), event("b"));
    when(kinesisClient.putRecords(any(PutRecordsRequest.class)))
        .thenReturn(
            PutRecordsResponse.builder()
                .failedRecordCount(0)
                .records(
                    PutRecordsResultEntry.builder()
                        .sequenceNumber("123")
                        .shardId("shard-0")
                        .build())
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

  static Stream<PutRecordsResultEntry> incompleteReceipts() {
    return Stream.of(
        PutRecordsResultEntry.builder().build(),
        PutRecordsResultEntry.builder().sequenceNumber("123").build(),
        PutRecordsResultEntry.builder().shardId("shard-0").build(),
        PutRecordsResultEntry.builder().sequenceNumber("").shardId("shard-0").build(),
        PutRecordsResultEntry.builder().sequenceNumber("123").shardId(" ").build());
  }

  @ParameterizedTest
  @MethodSource("incompleteReceipts")
  void boundedIncompleteReceiptPreservesUnknownBesideConfirmedAckAndRejection(
      PutRecordsResultEntry incompleteReceipt) throws Exception {
    var unknown = event("unknown");
    var accepted = event("accepted");
    var rejected = event("rejected");
    var events = new SimpleSinkCommand.PreparedInputEvents<RecordFleakData>();
    events.add(unknown, unknown);
    events.add(accepted, accepted);
    events.add(rejected, rejected);
    when(kinesisClient.putRecords(any(PutRecordsRequest.class)))
        .thenReturn(
            PutRecordsResponse.builder()
                .failedRecordCount(1)
                .records(
                    incompleteReceipt,
                    PutRecordsResultEntry.builder()
                        .sequenceNumber("123")
                        .shardId("shard-0")
                        .build(),
                    PutRecordsResultEntry.builder()
                        .errorCode("InternalFailure")
                        .errorMessage("rejected")
                        .build())
                .build());

    var result = flusher.flushBounded(events, Map.of(), hooks());

    assertEquals(1, result.successCount());
    assertEquals(serializer.encode(accepted).length, result.flushedDataSize());
    assertEquals(3L, result.effectOutcome().attemptedCount());
    assertEquals(1L, result.effectOutcome().acknowledgedCount());
    assertEquals(1L, result.effectOutcome().definiteFailureCount());
    assertEquals(1L, result.effectOutcome().unknownCount());
    assertEquals(0L, result.effectOutcome().notAttemptedCount());
    assertEquals(EffectOutcome.Delivery.PARTIAL, result.effectOutcome().delivery());
    assertEquals(2, result.errorOutputList().size());
    assertEquals(unknown, result.errorOutputList().getFirst().inputEvent());
    assertEquals(
        "Kinesis delivery acknowledgement unavailable",
        result.errorOutputList().getFirst().errorMessage());
    assertEquals(rejected, result.errorOutputList().getLast().inputEvent());
    verify(kinesisClient, times(1)).putRecords(any(PutRecordsRequest.class));
  }

  @Test
  void boundedStopBeforeRequestRetainsNotAttemptedReceiptAndDoesNotCallClient() {
    var events = new SimpleSinkCommand.PreparedInputEvents<RecordFleakData>();
    events.add(event("a"), event("a"));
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
    verifyNoInteractions(kinesisClient);
  }

  private static final String KINESIS_THROTTLE_DETAIL =
      "Rate exceeded for shard shardId-000000000000 in stream collector-stream under account"
          + " 123456789012.";

  private static PutRecordsResponse throttledEntry() {
    return PutRecordsResponse.builder()
        .failedRecordCount(1)
        .records(
            PutRecordsResultEntry.builder()
                .errorCode("ProvisionedThroughputExceededException")
                .errorMessage(KINESIS_THROTTLE_DETAIL)
                .build())
        .build();
  }

  private static KinesisException accessDenied() {
    String detail =
        "User: arn:aws:iam::123456789012:user/collector is not authorized to perform"
            + " kinesis:PutRecords on resource arn:aws:kinesis:us-east-1:123456789012:stream/collector";
    return (KinesisException)
        KinesisException.builder()
            .message(detail)
            .statusCode(400)
            .awsErrorDetails(
                AwsErrorDetails.builder()
                    .errorCode("AccessDeniedException")
                    .errorMessage(detail)
                    .build())
            .build();
  }

  @Test
  void flushNowNamesTheEntryErrorCodeInsteadOfTheKinesisMessage() {
    when(kinesisClient.putRecords(any(PutRecordsRequest.class))).thenReturn(throttledEntry());

    DestinationFailureException failure =
        assertThrows(
            DestinationFailureException.class,
            () -> flusher.flushNow(events(event("a")), Map.of()));

    assertEquals(
        "Kinesis put failed (ProvisionedThroughputExceededException)", failure.getMessage());
  }

  @Test
  void flushReportsTheEntryErrorCodeInsteadOfTheKinesisMessage() {
    when(kinesisClient.putRecords(any(PutRecordsRequest.class))).thenReturn(throttledEntry());

    SimpleSinkCommand.FlushResult result = flusher.flush(events(event("a")), Map.of());

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0,
            0,
            List.of(
                ErrorOutput.undelivered(
                    event("a"), "Kinesis put failed (ProvisionedThroughputExceededException)"))),
        result);
  }

  @Test
  void flushNowNamesTheAwsErrorCodeAndStatusInsteadOfTheKinesisMessage() {
    when(kinesisClient.putRecords(any(PutRecordsRequest.class))).thenThrow(accessDenied());

    DestinationFailureException failure =
        assertThrows(
            DestinationFailureException.class,
            () -> flusher.flushNow(events(event("a")), Map.of()));

    assertEquals("Kinesis put failed (AccessDeniedException, HTTP 400)", failure.getMessage());
  }

  @Test
  void flushNowNamesNoHostWhenKinesisCannotBeReached() {
    when(kinesisClient.putRecords(any(PutRecordsRequest.class)))
        .thenThrow(
            SdkClientException.create(
                "Unable to execute HTTP request: Connect to kinesis.collector.internal.example:443"
                    + " [kinesis.collector.internal.example/203.0.113.7] failed"));

    DestinationFailureException failure =
        assertThrows(
            DestinationFailureException.class,
            () -> flusher.flushNow(events(event("a")), Map.of()));

    assertEquals("Kinesis put failed", failure.getMessage());
  }

  @Test
  void boundedFlushReportsCodesInsteadOfKinesisMessages() {
    when(kinesisClient.putRecords(any(PutRecordsRequest.class)))
        .thenReturn(throttledEntry())
        .thenThrow(accessDenied());

    var rejected = flusher.flushBounded(events(event("a")), Map.of(), hooks());
    var failed = flusher.flushBounded(events(event("a")), Map.of(), hooks());

    assertEquals(
        List.of(
            List.of(
                new ErrorOutput(
                    event("a"), "Kinesis put failed (ProvisionedThroughputExceededException)")),
            List.of(
                new ErrorOutput(
                    event("a"), "Kinesis put failed (AccessDeniedException, HTTP 400)"))),
        List.of(rejected.errorOutputList(), failed.errorOutputList()));
  }
}
