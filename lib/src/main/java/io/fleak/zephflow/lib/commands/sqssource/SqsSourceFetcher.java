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

import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.commands.source.CommitStrategy;
import io.fleak.zephflow.lib.commands.source.FetchProgress;
import io.fleak.zephflow.lib.commands.source.Fetcher;
import io.fleak.zephflow.lib.commands.source.PerRecordCommitStrategy;
import io.fleak.zephflow.lib.commands.source.SourceBacklog;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.LongSupplier;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;

@Slf4j
public class SqsSourceFetcher implements Fetcher<SqsReceivedMessage> {

  private static final long BACKLOG_READ_INTERVAL_NANOS = Duration.ofSeconds(30).toNanos();

  private final SqsClient sqsClient;
  private final AwsCredentialsSource credentials;
  private final String queueUrl;
  private final int maxNumberOfMessages;
  private final int waitTimeSeconds;
  private final int visibilityTimeoutSeconds;
  private final ConcurrentLinkedQueue<Received> pendingReceived = new ConcurrentLinkedQueue<>();
  private final FetchProgress<Received> progress = new FetchProgress<>();
  private final SqsMessagesAwaitingDelete awaitingDelete;
  private final LongSupplier nanoClock;
  private Long lastBacklogReadNanos;
  private volatile SourceBacklog backlog = SourceBacklog.UNKNOWN;

  /** A fetcher whose client needs nothing closed besides itself. */
  public SqsSourceFetcher(
      SqsClient sqsClient,
      String queueUrl,
      int maxNumberOfMessages,
      int waitTimeSeconds,
      int visibilityTimeoutSeconds) {
    this(
        sqsClient,
        AwsCredentialsSource.processIdentity(),
        queueUrl,
        maxNumberOfMessages,
        waitTimeSeconds,
        visibilityTimeoutSeconds);
  }

  /** The fetcher closes {@code credentials} after {@code sqsClient}. */
  public SqsSourceFetcher(
      SqsClient sqsClient,
      AwsCredentialsSource credentials,
      String queueUrl,
      int maxNumberOfMessages,
      int waitTimeSeconds,
      int visibilityTimeoutSeconds) {
    this(
        sqsClient,
        credentials,
        queueUrl,
        maxNumberOfMessages,
        waitTimeSeconds,
        visibilityTimeoutSeconds,
        System::nanoTime);
  }

  SqsSourceFetcher(
      SqsClient sqsClient,
      AwsCredentialsSource credentials,
      String queueUrl,
      int maxNumberOfMessages,
      int waitTimeSeconds,
      int visibilityTimeoutSeconds,
      LongSupplier nanoClock) {
    this.nanoClock = nanoClock;
    this.sqsClient = sqsClient;
    this.credentials = credentials;
    this.queueUrl = queueUrl;
    this.maxNumberOfMessages = maxNumberOfMessages;
    this.waitTimeSeconds = waitTimeSeconds;
    this.visibilityTimeoutSeconds = visibilityTimeoutSeconds;
    this.awaitingDelete =
        new SqsMessagesAwaitingDelete(
            sqsClient, queueUrl, waitTimeSeconds, visibilityTimeoutSeconds, nanoClock);
  }

  private record Received(String receiptHandle, long visibleAgainNanos) {}

  @Override
  public List<SqsReceivedMessage> fetch() {
    maybeReadBacklog();
    awaitingDelete.extendVisibilityThroughReceive();
    ReceiveMessageRequest request =
        ReceiveMessageRequest.builder()
            .queueUrl(queueUrl)
            .maxNumberOfMessages(maxNumberOfMessages)
            .waitTimeSeconds(waitTimeSeconds)
            .visibilityTimeout(visibilityTimeoutSeconds)
            .build();

    ReceiveMessageResponse response = sqsClient.receiveMessage(request);
    List<Message> messages = response.messages();

    if (messages == null || messages.isEmpty()) {
      log.debug("No messages received from SQS queue: {}", queueUrl);
      pendingReceived.addAll(progress.next(List.of()));
      return List.of();
    }

    long visibleAgainNanos = awaitingDelete.visibleAgainNanosOfReceiveNow();
    List<SqsReceivedMessage> result = new ArrayList<>(messages.size());
    List<Received> received = new ArrayList<>(messages.size());
    for (Message message : messages) {
      SqsReceivedMessage receivedMessage =
          new SqsReceivedMessage(
              message.body().getBytes(StandardCharsets.UTF_8),
              message.messageId(),
              message.receiptHandle());
      received.add(new Received(message.receiptHandle(), visibleAgainNanos));
      result.add(receivedMessage);
    }

    pendingReceived.addAll(progress.next(received));

    log.debug("Fetched {} messages from SQS queue: {}", result.size(), queueUrl);
    return result;
  }

  @Override
  public SourceBacklog backlog() {
    return backlog;
  }

  private void maybeReadBacklog() {
    long now = nanoClock.getAsLong();
    if (lastBacklogReadNanos != null && now - lastBacklogReadNanos < BACKLOG_READ_INTERVAL_NANOS) {
      return;
    }
    lastBacklogReadNanos = now;
    try {
      String depth =
          sqsClient
              .getQueueAttributes(
                  GetQueueAttributesRequest.builder()
                      .queueUrl(queueUrl)
                      .attributeNames(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES)
                      .build())
              .attributes()
              .get(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES);
      backlog =
          depth == null
              ? SourceBacklog.UNKNOWN
              : SourceBacklog.records(Long.parseLong(depth), null);
    } catch (Exception e) {
      log.debug("could not read the depth of SQS queue {}", queueUrl, e);
      backlog = SourceBacklog.UNKNOWN;
    }
  }

  @Override
  public boolean isExhausted() {
    return false;
  }

  @Override
  public Committer committer() {
    return new PositionCommitter() {
      @Override
      public void commit() {
        pendingReceived.addAll(progress.rest());
        delete(takePending());
      }

      @Override
      public Position positionThrough(int handledRecords) {
        pendingReceived.addAll(progress.through(handledRecords));
        List<Received> handled = takePending();
        handled.forEach(
            message -> awaitingDelete.add(message.receiptHandle(), message.visibleAgainNanos()));
        return () -> {
          handled.forEach(message -> awaitingDelete.remove(message.receiptHandle()));
          delete(handled);
        };
      }
    };
  }

  private List<Received> takePending() {
    List<Received> taken = new ArrayList<>();
    Received received;
    while ((received = pendingReceived.poll()) != null) {
      taken.add(received);
    }
    return taken;
  }

  private void delete(List<Received> messages) {
    for (Received message : messages) {
      String receiptHandle = message.receiptHandle();
      try {
        DeleteMessageRequest deleteRequest =
            DeleteMessageRequest.builder().queueUrl(queueUrl).receiptHandle(receiptHandle).build();
        sqsClient.deleteMessage(deleteRequest);
      } catch (Exception e) {
        log.error("Failed to delete SQS message with receiptHandle: {}", receiptHandle, e);
      }
    }
  }

  @Override
  public CommitStrategy commitStrategy() {
    return PerRecordCommitStrategy.INSTANCE;
  }

  @Override
  public void close() throws IOException {
    try {
      if (sqsClient != null) {
        sqsClient.close();
      }
    } finally {
      credentials.close();
    }
  }
}
