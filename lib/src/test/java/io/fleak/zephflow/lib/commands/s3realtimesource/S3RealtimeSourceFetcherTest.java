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
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.lib.commands.source.Fetcher;
import io.fleak.zephflow.lib.dlq.DlqMetadata;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.*;

class S3RealtimeSourceFetcherTest {

  private static final String QUEUE_URL =
      "https://sqs.us-east-1.amazonaws.com/123456789012/test-queue";
  private static final int MAX_RETRIES = 3;
  private static final String PLAIN_JSON =
      "{\"event_id\":1,\"user\":\"alice\",\"action\":\"login\"}";
  private static final String NOT_S3_ERROR =
      "NOT_S3_NOTIFICATION sqs message\nAction: this queue receives messages that are not S3 event"
          + " notifications: to read ordinary events from it use the AWS SQS source instead; for S3"
          + " events routed through EventBridge, send S3 event notifications to this queue directly"
          + " or through SNS; otherwise stop whatever sends them here\nnot an S3 event"
          + " notification: no \"Records\" array";

  private SqsClient sqsClient;
  private S3Client s3Client;
  private S3RegionalClientProvider s3Clients;
  private DlqWriter dlqWriter;
  private FleakCounter deserializeFailureCounter;
  private Queue<String> confirmed;
  private S3RealtimeSourceFetcher fetcher;

  @BeforeEach
  void setUp() {
    sqsClient = mock(SqsClient.class);
    s3Client = mock(S3Client.class);
    s3Clients = new S3RegionalClientProvider(region -> s3Client);
    dlqWriter = mock(DlqWriter.class);
    deserializeFailureCounter = mock(FleakCounter.class);
    confirmed = new ConcurrentLinkedQueue<>();
    fetcher = newFetcher(dlqWriter);
  }

  private S3RealtimeSourceFetcher newFetcher(DlqWriter dlq) {
    return new S3RealtimeSourceFetcher(
        sqsClient,
        s3Clients,
        List.of(),
        QUEUE_URL,
        10,
        20,
        30,
        MAX_RETRIES,
        dlq,
        "nodeId",
        deserializeFailureCounter,
        confirmed);
  }

  private static Message message(String id, String receipt, int receiveCount, String body) {
    return Message.builder()
        .messageId(id)
        .receiptHandle(receipt)
        .body(body)
        .attributes(
            Map.of(
                MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT, String.valueOf(receiveCount)))
        .build();
  }

  private static String objectCreated(String bucket, String key) {
    return "{\"Records\":[{\"eventName\":\"ObjectCreated:Put\",\"awsRegion\":\"us-east-1\",\"s3\":{\"bucket\":{\"name\":\""
        + bucket
        + "\"},\"object\":{\"key\":\""
        + key
        + "\"}}}]}";
  }

  private void stubReceive(Message... messages) {
    when(sqsClient.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(ReceiveMessageResponse.builder().messages(messages).build());
  }

  @Test
  void fetch_validObjectCreatedMessage() {
    stubReceive(message("msg-1", "receipt-1", 1, objectCreated("b", "k.json")));

    List<S3EventMessage> result = fetcher.fetch();

    assertEquals(
        List.of(
            new S3EventMessage(
                "msg-1",
                "receipt-1",
                objectCreated("b", "k.json"),
                List.of(new S3ObjectRef("b", "k.json", "us-east-1")))),
        result);
    verify(sqsClient, never()).deleteMessage(any(DeleteMessageRequest.class));
    verifyNoInteractions(dlqWriter);
  }

  @Test
  void fetch_testEventDeletedAndNotEmitted() {
    stubReceive(
        message("msg-1", "receipt-1", 1, "{\"Service\":\"Amazon S3\",\"Event\":\"s3:TestEvent\"}"));

    List<S3EventMessage> result = fetcher.fetch();

    assertTrue(result.isEmpty());
    verify(sqsClient).deleteMessage(deleteFor("receipt-1"));
    verifyNoInteractions(dlqWriter, deserializeFailureCounter);
  }

  @Test
  void fetch_objectRemovedDeletedAndNotCounted() {
    stubReceive(
        message(
            "msg-1",
            "receipt-1",
            1,
            "{\"Records\":[{\"eventName\":\"ObjectRemoved:Delete\",\"s3\":{\"bucket\":{\"name\":\"b\"},\"object\":{\"key\":\"k\"}}}]}"));

    List<S3EventMessage> result = fetcher.fetch();

    assertTrue(result.isEmpty());
    verify(sqsClient).deleteMessage(deleteFor("receipt-1"));
    verifyNoInteractions(dlqWriter, deserializeFailureCounter);
  }

  @Test
  void notificationFailuresAreFlagged() {
    String retried = objectCreated("b", "k.json");
    stubReceive(
        message("msg-1", "receipt-1", 1, "not-json"),
        message("msg-2", "receipt-2", 1, PLAIN_JSON),
        message("msg-3", "receipt-3", MAX_RETRIES + 1, retried));

    assertTrue(fetcher.fetch().isEmpty());

    ArgumentCaptor<SerializedEvent> written = ArgumentCaptor.forClass(SerializedEvent.class);
    verify(dlqWriter, times(3)).writeToDlq(anyLong(), written.capture(), any(), eq("nodeId"));
    List<String> bodies = List.of("not-json", PLAIN_JSON, retried);
    for (int i = 0; i < 3; i++) {
      SerializedEvent entry = written.getAllValues().get(i);
      assertEquals("msg-" + (i + 1), new String(entry.key(), StandardCharsets.UTF_8));
      assertEquals(bodies.get(i), new String(entry.value(), StandardCharsets.UTF_8));
      assertEquals(DlqMetadata.SOURCE_DATA_FLAG, entry.metadata());
    }
  }

  @Test
  void fetch_exceededMaxRetriesDeadLetteredAndDeleted() {
    stubReceive(message("msg-1", "receipt-1", MAX_RETRIES + 1, objectCreated("b", "k.json")));

    List<S3EventMessage> result = fetcher.fetch();

    assertTrue(result.isEmpty());
    verify(dlqWriter)
        .writeToDlq(
            anyLong(),
            any(),
            eq(
                "RETRIES_EXCEEDED s3 notification\nAction: the message was received more than"
                    + " maxRetries times without finishing: check this source's earlier DLQ"
                    + " entries and logs for why, raise visibilityTimeoutSeconds so a whole receive"
                    + " finishes in time (or lower maxNumberOfMessages), or raise maxRetries; then"
                    + " send this notification again\nreceived "
                    + (MAX_RETRIES + 1)
                    + " times, over maxRetries="
                    + MAX_RETRIES),
            eq("nodeId"));
    verify(sqsClient).deleteMessage(deleteFor("receipt-1"));
    verifyNoInteractions(deserializeFailureCounter);
  }

  @Test
  void fetch_exceededMaxRetriesNoDlqStillDeleted() {
    fetcher = newFetcher(null);
    stubReceive(message("msg-1", "receipt-1", MAX_RETRIES + 1, objectCreated("b", "k.json")));

    List<S3EventMessage> result = fetcher.fetch();

    assertTrue(result.isEmpty());
    verify(sqsClient).deleteMessage(deleteFor("receipt-1"));
    verifyNoInteractions(deserializeFailureCounter);
  }

  @Test
  void fetch_malformedMessageDeadLetteredAndDeleted() {
    stubReceive(message("msg-1", "receipt-1", 1, "not-json"));

    List<S3EventMessage> result = fetcher.fetch();

    assertTrue(result.isEmpty());
    verify(dlqWriter)
        .writeToDlq(
            anyLong(),
            any(),
            eq(
                "MALFORMED s3 notification\nAction: check that only S3 event notifications in"
                    + " S3's JSON format are sent to this queue, and fix what sends the others"
                    + "\nfailed to parse S3 event notification: malformed S3 event notification"),
            eq("nodeId"));
    verify(sqsClient).deleteMessage(deleteFor("receipt-1"));
    verify(deserializeFailureCounter).increase(Map.of());
  }

  @Test
  void fetch_malformedMessageWithoutDlqKeptAndCounted() {
    fetcher = newFetcher(null);
    stubReceive(message("msg-1", "receipt-1", 1, "not-json"));

    List<S3EventMessage> result = fetcher.fetch();

    assertTrue(result.isEmpty());
    verify(sqsClient, never()).deleteMessage(any(DeleteMessageRequest.class));
    verify(deserializeFailureCounter).increase(Map.of());
  }

  @Test
  void fetch_plainJsonDeadLetteredDeletedAndCounted() {
    stubReceive(message("msg-1", "receipt-1", 1, PLAIN_JSON));

    List<S3EventMessage> result = fetcher.fetch();

    assertTrue(result.isEmpty());
    verify(dlqWriter).writeToDlq(anyLong(), any(), eq(NOT_S3_ERROR), eq("nodeId"));
    verify(sqsClient).deleteMessage(deleteFor("receipt-1"));
    verify(deserializeFailureCounter).increase(Map.of());
  }

  @Test
  void fetch_deadLetteredMessagesAreDeletedOnlyAfterOneDlqFlush() {
    stubReceive(
        message("msg-1", "receipt-1", 1, PLAIN_JSON),
        message("msg-2", "receipt-2", MAX_RETRIES + 1, objectCreated("b", "k.json")),
        message("msg-3", "receipt-3", 1, "not-json"));

    fetcher.fetch();

    InOrder order = inOrder(dlqWriter, sqsClient);
    order.verify(dlqWriter, times(3)).writeToDlq(anyLong(), any(), anyString(), eq("nodeId"));
    order.verify(dlqWriter).flush();
    order.verify(sqsClient).deleteMessage(deleteFor("receipt-1"));
    order.verify(sqsClient).deleteMessage(deleteFor("receipt-2"));
    order.verify(sqsClient).deleteMessage(deleteFor("receipt-3"));
  }

  @Test
  void fetch_plainJsonWithoutDlqKeptInQueueAndCounted() {
    fetcher = newFetcher(null);
    Message[] messages = new Message[10];
    for (int i = 0; i < messages.length; i++) {
      messages[i] = message("msg-" + i, "receipt-" + i, 1, "{\"event_id\":" + i + "}");
    }
    stubReceive(messages);

    List<S3EventMessage> result = fetcher.fetch();

    assertTrue(result.isEmpty());
    verify(sqsClient, never()).deleteMessage(any(DeleteMessageRequest.class));
    verify(deserializeFailureCounter, times(10)).increase(Map.of());
  }

  @Test
  void fetch_plainJsonDoesNotBlockValidSiblings() {
    stubReceive(
        message("msg-1", "receipt-1", 1, PLAIN_JSON),
        message("msg-2", "receipt-2", 1, objectCreated("b", "k.json")));

    List<S3EventMessage> result = fetcher.fetch();

    assertEquals(1, result.size());
    assertEquals("msg-2", result.getFirst().messageId());
    verify(sqsClient).deleteMessage(deleteFor("receipt-1"));
    verify(sqsClient, never()).deleteMessage(deleteFor("receipt-2"));
  }

  @Test
  void committer_deletesOnlyConfirmedHandles() throws Exception {
    confirmed.add("receipt-confirmed");

    fetcher.committer().commit();

    verify(sqsClient).deleteMessage(deleteFor("receipt-confirmed"));
    verify(sqsClient, never()).deleteMessage(deleteFor("receipt-unprocessed"));
    assertTrue(confirmed.isEmpty());
  }

  @Test
  void aPositionDeletesItsConfirmedMessagesOnlyWhenCommitted() throws Exception {
    Fetcher.PositionCommitter committer = (Fetcher.PositionCommitter) fetcher.committer();
    confirmed.add("receipt-confirmed");

    Fetcher.Position position = committer.positionThrough(1);
    verify(sqsClient, never()).deleteMessage(any(DeleteMessageRequest.class));

    position.commit();
    verify(sqsClient).deleteMessage(deleteFor("receipt-confirmed"));
  }

  @Test
  void messagesAwaitingDeleteStayInvisibleWhileTheSourceWaitsForTheSinks() throws Exception {
    AtomicLong nanos = new AtomicLong();
    List<ChangeMessageVisibilityBatchRequest> extensions = new ArrayList<>();
    when(sqsClient.changeMessageVisibilityBatch(any(ChangeMessageVisibilityBatchRequest.class)))
        .thenAnswer(
            call -> {
              extensions.add(call.getArgument(0));
              return ChangeMessageVisibilityBatchResponse.builder().build();
            });
    when(sqsClient.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(
            ReceiveMessageResponse.builder()
                .messages(
                    message("m1", "r1", 1, objectCreated("b", "k1")),
                    message("m2", "r2", 1, objectCreated("b", "k2")))
                .build())
        .thenReturn(ReceiveMessageResponse.builder().build());
    S3RealtimeSourceFetcher clockedFetcher =
        new S3RealtimeSourceFetcher(
            sqsClient,
            s3Clients,
            List.of(),
            QUEUE_URL,
            10,
            20,
            30,
            MAX_RETRIES,
            dlqWriter,
            "nodeId",
            deserializeFailureCounter,
            confirmed,
            nanos::get);
    Fetcher.PositionCommitter committer = (Fetcher.PositionCommitter) clockedFetcher.committer();

    clockedFetcher.fetch();
    confirmed.add("r1");
    Fetcher.Position first = committer.positionThrough(1);
    confirmed.add("r2");
    Fetcher.Position second = committer.positionThrough(2);
    nanos.set(Duration.ofSeconds(4).toNanos());
    clockedFetcher.fetch();
    List<ChangeMessageVisibilityBatchRequest> beforeTheyCouldLapse = List.copyOf(extensions);
    nanos.set(Duration.ofSeconds(6).toNanos());
    clockedFetcher.fetch();
    first.commit();
    second.commit();
    nanos.set(Duration.ofSeconds(60).toNanos());
    clockedFetcher.fetch();

    assertEquals(List.of(), beforeTheyCouldLapse);
    assertEquals(
        List.of(
            ChangeMessageVisibilityBatchRequest.builder()
                .queueUrl(QUEUE_URL)
                .entries(visibility("0", "r1"), visibility("1", "r2"))
                .build()),
        extensions,
        "extended once their visibility could lapse during the next receive, not after the delete");
  }

  private static ChangeMessageVisibilityBatchRequestEntry visibility(
      String id, String receiptHandle) {
    return ChangeMessageVisibilityBatchRequestEntry.builder()
        .id(id)
        .receiptHandle(receiptHandle)
        .visibilityTimeout(30)
        .build();
  }

  @Test
  void isExhausted_alwaysFalse() {
    assertFalse(fetcher.isExhausted());
  }

  @Test
  void close_closesClients() throws Exception {
    s3Clients.clientFor("us-east-1");
    fetcher.close();
    verify(sqsClient).close();
    verify(s3Client).close();
    // The DLQ writer is owned/closed by the execution context, not the fetcher.
    verify(dlqWriter, never()).close();
  }

  @Test
  void closeAttemptsS3AfterSqsFailureAndPropagatesBothErrorsWithNodeContext() {
    RuntimeException sqsFailure = new IllegalStateException("sqs failed");
    RuntimeException s3Failure = new IllegalStateException("s3 failed");
    s3Clients.clientFor("us-east-1");
    doThrow(sqsFailure).when(sqsClient).close();
    doThrow(s3Failure).when(s3Client).close();

    RuntimeException error = assertThrows(RuntimeException.class, fetcher::close);
    assertTrue(error.getMessage().contains("nodeId"));
    assertSame(sqsFailure, error.getCause());
    assertEquals(1, error.getSuppressed().length);
    Throwable regionalFailure = error.getSuppressed()[0].getCause();
    assertTrue(regionalFailure.getMessage().contains("us-east-1"));
    assertSame(s3Failure, regionalFailure.getCause());
    verify(sqsClient).close();
    verify(s3Client).close();
  }

  private static DeleteMessageRequest deleteFor(String receiptHandle) {
    return argThat(
        (DeleteMessageRequest r) ->
            r != null && QUEUE_URL.equals(r.queueUrl()) && receiptHandle.equals(r.receiptHandle()));
  }
}
