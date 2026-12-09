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
  private final String queueUrl;
  private final int maxNumberOfMessages;
  private final int waitTimeSeconds;
  private final int visibilityTimeoutSeconds;
  private final ConcurrentLinkedQueue<String> pendingReceiptHandles = new ConcurrentLinkedQueue<>();
  private final FetchProgress<String> progress = new FetchProgress<>();
  private final LongSupplier nanoClock;
  private Long lastBacklogReadNanos;
  private volatile SourceBacklog backlog = SourceBacklog.UNKNOWN;

  public SqsSourceFetcher(
      SqsClient sqsClient,
      String queueUrl,
      int maxNumberOfMessages,
      int waitTimeSeconds,
      int visibilityTimeoutSeconds) {
    this(
        sqsClient,
        queueUrl,
        maxNumberOfMessages,
        waitTimeSeconds,
        visibilityTimeoutSeconds,
        System::nanoTime);
  }

  SqsSourceFetcher(
      SqsClient sqsClient,
      String queueUrl,
      int maxNumberOfMessages,
      int waitTimeSeconds,
      int visibilityTimeoutSeconds,
      LongSupplier nanoClock) {
    this.nanoClock = nanoClock;
    this.sqsClient = sqsClient;
    this.queueUrl = queueUrl;
    this.maxNumberOfMessages = maxNumberOfMessages;
    this.waitTimeSeconds = waitTimeSeconds;
    this.visibilityTimeoutSeconds = visibilityTimeoutSeconds;
  }

  @Override
  public List<SqsReceivedMessage> fetch() {
    maybeReadBacklog();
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
      pendingReceiptHandles.addAll(progress.next(List.of()));
      return List.of();
    }

    List<SqsReceivedMessage> result = new ArrayList<>(messages.size());
    List<String> receiptHandles = new ArrayList<>(messages.size());
    for (Message message : messages) {
      SqsReceivedMessage receivedMessage =
          new SqsReceivedMessage(
              message.body().getBytes(StandardCharsets.UTF_8),
              message.messageId(),
              message.receiptHandle());
      receiptHandles.add(message.receiptHandle());
      result.add(receivedMessage);
    }

    pendingReceiptHandles.addAll(progress.next(receiptHandles));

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
        pendingReceiptHandles.addAll(progress.rest());
        delete(takePending());
      }

      @Override
      public Position positionThrough(int handledRecords) {
        pendingReceiptHandles.addAll(progress.through(handledRecords));
        List<String> handled = takePending();
        return () -> delete(handled);
      }
    };
  }

  private List<String> takePending() {
    List<String> taken = new ArrayList<>();
    String receiptHandle;
    while ((receiptHandle = pendingReceiptHandles.poll()) != null) {
      taken.add(receiptHandle);
    }
    return taken;
  }

  private void delete(List<String> receiptHandles) {
    for (String receiptHandle : receiptHandles) {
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
    if (sqsClient != null) {
      sqsClient.close();
    }
  }
}
