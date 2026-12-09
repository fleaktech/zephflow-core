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

import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.execution.EffectOutcome;
import io.fleak.zephflow.api.execution.ExecutionHooks;
import io.fleak.zephflow.api.execution.ExecutionStoppedException;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.BoundedFlushException;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.BatchEntryIdsNotDistinctException;
import software.amazon.awssdk.services.sqs.model.BatchRequestTooLongException;
import software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry;
import software.amazon.awssdk.services.sqs.model.EmptyBatchRequestException;
import software.amazon.awssdk.services.sqs.model.InvalidBatchEntryIdException;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchResponse;
import software.amazon.awssdk.services.sqs.model.TooManyEntriesInBatchRequestException;

@Slf4j
public class SqsSinkFlusher implements SimpleSinkCommand.Flusher<SqsOutboundMessage> {

  private final SqsClient sqsClient;
  private final String queueUrl;

  public SqsSinkFlusher(SqsClient sqsClient, String queueUrl) {
    this.sqsClient = sqsClient;
    this.queueUrl = queueUrl;
  }

  @Override
  public SimpleSinkCommand.FlushResult flush(
      SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> preparedInputEvents,
      Map<String, String> metricTags) {
    return send(preparedInputEvents).result();
  }

  /**
   * Throws when SQS could not take the records: a failed call or a batch entry SQS failed on its
   * own side. Entries SQS rejected as the sender's fault, and a batch it rejected for its content,
   * come back as error results.
   */
  @Override
  public SimpleSinkCommand.FlushResult flushNow(
      SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> preparedInputEvents,
      Map<String, String> metricTags) {
    SendOutcome outcome = send(preparedInputEvents);
    if (outcome.destinationFailure() == null) {
      return outcome.result();
    }
    throw new DestinationFailureException(outcome.destinationFailure(), outcome.recordErrors());
  }

  private SendOutcome send(
      SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> preparedInputEvents) {
    List<SqsOutboundMessage> messages = preparedInputEvents.preparedList();
    if (messages.isEmpty()) {
      return new SendOutcome(new SimpleSinkCommand.FlushResult(0, 0, List.of()), List.of(), null);
    }

    List<SendMessageBatchRequestEntry> entries = new ArrayList<>(messages.size());
    List<ErrorOutput> errorOutputs = new ArrayList<>();
    List<ErrorOutput> recordErrors = new ArrayList<>();
    List<Integer> messageSizes = new ArrayList<>();

    for (int i = 0; i < messages.size(); i++) {
      SqsOutboundMessage message = messages.get(i);
      RecordFleakData rawEvent = preparedInputEvents.rawAndPreparedList().get(i).getLeft();

      try {
        SendMessageBatchRequestEntry.Builder entryBuilder =
            SendMessageBatchRequestEntry.builder()
                .id(String.valueOf(i))
                .messageBody(message.body());

        if (message.messageGroupId() != null) {
          entryBuilder.messageGroupId(message.messageGroupId());
        }
        if (message.deduplicationId() != null) {
          entryBuilder.messageDeduplicationId(message.deduplicationId());
        }

        int size = message.body().getBytes(StandardCharsets.UTF_8).length;
        entries.add(entryBuilder.build());
        messageSizes.add(size);
      } catch (Exception e) {
        ErrorOutput error =
            new ErrorOutput(rawEvent, "Failed to prepare SQS message: " + e.getMessage());
        errorOutputs.add(error);
        recordErrors.add(error);
        messageSizes.add(0);
      }
    }

    if (entries.isEmpty()) {
      return new SendOutcome(
          new SimpleSinkCommand.FlushResult(0, 0, errorOutputs), recordErrors, null);
    }

    SendMessageBatchRequest batchRequest =
        SendMessageBatchRequest.builder().queueUrl(queueUrl).entries(entries).build();

    SendMessageBatchResponse response;
    try {
      response = sqsClient.sendMessageBatch(batchRequest);
    } catch (Exception e) {
      log.error("SQS batch send failed", e);
      boolean contentRejected = rejectsTheBatchContent(e);
      for (SendMessageBatchRequestEntry entry : entries) {
        RecordFleakData rawEvent =
            preparedInputEvents.rawAndPreparedList().get(Integer.parseInt(entry.id())).getLeft();
        ErrorOutput error = new ErrorOutput(rawEvent, "SQS client error: " + e.getMessage());
        errorOutputs.add(error);
        if (contentRejected) {
          recordErrors.add(error);
        }
      }
      return new SendOutcome(
          new SimpleSinkCommand.FlushResult(0, 0, errorOutputs),
          recordErrors,
          contentRejected ? null : e);
    }

    int successCount = response.successful() != null ? response.successful().size() : 0;
    long flushedDataSize = 0;

    if (response.successful() != null) {
      for (var success : response.successful()) {
        int index = Integer.parseInt(success.id());
        flushedDataSize += messageSizes.get(index);
      }
    }

    Exception destinationFailure = null;
    if (response.failed() != null) {
      for (BatchResultErrorEntry failed : response.failed()) {
        int index = Integer.parseInt(failed.id());
        RecordFleakData rawEvent = preparedInputEvents.rawAndPreparedList().get(index).getLeft();
        String message =
            String.format("SQS batch send failed: %s - %s", failed.code(), failed.message());
        ErrorOutput error = new ErrorOutput(rawEvent, message);
        errorOutputs.add(error);
        if (Boolean.TRUE.equals(failed.senderFault())) {
          recordErrors.add(error);
        } else if (destinationFailure == null) {
          destinationFailure = new IllegalStateException(message);
        }
      }
    }

    log.debug(
        "SQS flush completed: {} successful, {} failed",
        successCount,
        response.failed() != null ? response.failed().size() : 0);

    return new SendOutcome(
        new SimpleSinkCommand.FlushResult(successCount, flushedDataSize, errorOutputs),
        recordErrors,
        destinationFailure);
  }

  /** SQS rejected the batch for what it holds, such as its total size, so a retry fails again. */
  private static boolean rejectsTheBatchContent(Exception failure) {
    return failure instanceof BatchRequestTooLongException
        || failure instanceof TooManyEntriesInBatchRequestException
        || failure instanceof BatchEntryIdsNotDistinctException
        || failure instanceof InvalidBatchEntryIdException
        || failure instanceof EmptyBatchRequestException;
  }

  /**
   * @param recordErrors errors of records SQS rejected on their own content
   * @param destinationFailure why SQS could not take records, or null when it could
   */
  private record SendOutcome(
      SimpleSinkCommand.FlushResult result,
      List<ErrorOutput> recordErrors,
      Exception destinationFailure) {}

  @Override
  public SimpleSinkCommand.FlushResult flushBounded(
      SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> events,
      Map<String, String> metricTags,
      ExecutionHooks hooks) {
    List<SendMessageBatchRequestEntry> entries = new ArrayList<>();
    Map<String, RecordFleakData> submitted = new LinkedHashMap<>();
    Map<String, Integer> sizes = new LinkedHashMap<>();
    List<ErrorOutput> errors = new ArrayList<>();
    for (int index = 0; index < events.rawAndPreparedList().size(); index++) {
      var pair = events.rawAndPreparedList().get(index);
      try {
        var message = pair.getRight();
        String id = String.valueOf(index);
        int size = message.body().getBytes(StandardCharsets.UTF_8).length;
        var entry =
            SendMessageBatchRequestEntry.builder()
                .id(id)
                .messageBody(message.body())
                .messageGroupId(message.messageGroupId())
                .messageDeduplicationId(message.deduplicationId())
                .build();
        entries.add(entry);
        submitted.put(id, pair.getLeft());
        sizes.put(id, size);
      } catch (Exception failure) {
        errors.add(
            new ErrorOutput(
                pair.getLeft(), "Failed to prepare SQS message: " + failure.getMessage()));
      }
    }
    long notAttempted = events.rawAndPreparedList().size() - entries.size();
    if (entries.isEmpty()) return boundedResult(0, 0, notAttempted, 0, notAttempted, 0, errors);
    try {
      hooks.control().checkpoint();
    } catch (ExecutionStoppedException stopped) {
      throw new BoundedFlushException(
          boundedResult(0, 0, notAttempted, 0, events.rawAndPreparedList().size(), 0, errors),
          stopped);
    }
    Set<String> acknowledged = new HashSet<>();
    Set<String> rejected = new HashSet<>();
    try {
      var response =
          sqsClient.sendMessageBatch(
              SendMessageBatchRequest.builder().queueUrl(queueUrl).entries(entries).build());
      if (response == null)
        throw new IllegalStateException("Received null response from SQS client");
      for (var success : response.successful()) {
        if (submitted.containsKey(success.id())) acknowledged.add(success.id());
      }
      for (var failure : response.failed()) {
        if (submitted.containsKey(failure.id())
            && !acknowledged.contains(failure.id())
            && rejected.add(failure.id()))
          errors.add(
              new ErrorOutput(
                  submitted.get(failure.id()),
                  "SQS batch send failed: " + failure.code() + " - " + failure.message()));
      }
      for (var item : submitted.entrySet()) {
        if (!acknowledged.contains(item.getKey()) && !rejected.contains(item.getKey()))
          errors.add(new ErrorOutput(item.getValue(), "SQS delivery acknowledgement unavailable"));
      }
    } catch (Exception failure) {
      for (var item : submitted.entrySet()) {
        if (!acknowledged.contains(item.getKey()) && !rejected.contains(item.getKey()))
          errors.add(new ErrorOutput(item.getValue(), "SQS client error: " + failure.getMessage()));
      }
    }
    long bytes = acknowledged.stream().mapToLong(sizes::get).sum();
    return boundedResult(
        entries.size(),
        acknowledged.size(),
        rejected.size() + notAttempted,
        entries.size() - acknowledged.size() - rejected.size(),
        notAttempted,
        bytes,
        errors);
  }

  private static SimpleSinkCommand.FlushResult boundedResult(
      long attempted,
      long acknowledged,
      long rejected,
      long unknown,
      long notAttempted,
      long bytes,
      List<ErrorOutput> errors) {
    EffectOutcome.Delivery delivery =
        attempted == 0
            ? rejected > 0 ? EffectOutcome.Delivery.FAILED : EffectOutcome.Delivery.NOT_ATTEMPTED
            : acknowledged == attempted && notAttempted == 0
                ? EffectOutcome.Delivery.ACKNOWLEDGED
                : acknowledged > 0
                    ? EffectOutcome.Delivery.PARTIAL
                    : unknown > 0 ? EffectOutcome.Delivery.UNKNOWN : EffectOutcome.Delivery.FAILED;
    return new SimpleSinkCommand.FlushResult(
        (int) acknowledged,
        bytes,
        errors,
        new EffectOutcome(
            attempted,
            acknowledged,
            rejected,
            unknown,
            notAttempted,
            "sqs_send_message_batch_receipt",
            delivery));
  }

  @Override
  public void close() {
    if (sqsClient != null) {
      sqsClient.close();
    }
  }
}
