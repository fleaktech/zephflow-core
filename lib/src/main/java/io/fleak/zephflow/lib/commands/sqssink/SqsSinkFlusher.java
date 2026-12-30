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
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.aws.AwsErrors;
import io.fleak.zephflow.lib.commands.sink.BoundedFlushException;
import io.fleak.zephflow.lib.commands.sink.DestinationErrors;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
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

  /** SQS takes at most 1 MiB in one message and in one SendMessageBatch call. */
  static final int MAX_REQUEST_BYTES = 1_048_576;

  private static final String SEND_FAILED = "SQS send failed";

  private final SqsClient sqsClient;
  private final AwsCredentialsSource credentials;
  private final String queueUrl;

  public SqsSinkFlusher(SqsClient sqsClient, AwsCredentialsSource credentials, String queueUrl) {
    this.sqsClient = sqsClient;
    this.credentials = credentials;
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
   * own side. Entries SQS rejected as the sender's fault, a batch it rejected for its content, and
   * a message over the size limit come back as error results.
   */
  @Override
  public SimpleSinkCommand.FlushResult flushNow(
      SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> preparedInputEvents,
      Map<String, String> metricTags) {
    SendOutcome outcome = send(preparedInputEvents);
    if (outcome.destinationFailure() == null) {
      return outcome.result();
    }
    throw outcome.destinationFailure();
  }

  /**
   * Sends the messages in calls within the SQS limits. Stops at the first failure on the SQS side,
   * so a retry cannot put a later message of a FIFO group ahead of an earlier one.
   */
  private SendOutcome send(
      SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> preparedInputEvents) {
    PreparedEntries prepared = prepare(preparedInputEvents);
    List<ErrorOutput> errorOutputs = new ArrayList<>(prepared.errors());
    List<ErrorOutput> recordErrors = new ArrayList<>(prepared.errors());
    List<List<Entry>> batches = splitIntoBatches(prepared.entries());
    int successCount = 0;
    long flushedDataSize = 0;
    String destinationFailureMessage = null;

    for (int position = 0; position < batches.size(); position++) {
      List<Entry> batch = batches.get(position);
      Map<String, Entry> entriesById = byId(batch);
      SendMessageBatchResponse response;
      try {
        response = sqsClient.sendMessageBatch(request(batch));
      } catch (Exception e) {
        log.error("SQS batch send failed", e);
        String message = AwsErrors.describe(SEND_FAILED, e);
        if (rejectsTheBatchContent(e)) {
          List<ErrorOutput> rejected = errorsFor(batch, message, false);
          errorOutputs.addAll(rejected);
          recordErrors.addAll(rejected);
          continue;
        }
        errorOutputs.addAll(errorsFor(unsent(batches, position), message, true));
        return new SendOutcome(
            new SimpleSinkCommand.FlushResult(successCount, flushedDataSize, errorOutputs),
            new DestinationFailureException(message, e, recordErrors));
      }

      for (var success : response.successful()) {
        successCount++;
        flushedDataSize += entriesById.get(success.id()).size();
      }
      for (BatchResultErrorEntry failed : response.failed()) {
        String message = DestinationErrors.describe(SEND_FAILED, failed.code());
        boolean senderFault = Boolean.TRUE.equals(failed.senderFault());
        ErrorOutput error =
            new ErrorOutput(entriesById.get(failed.id()).event(), message, !senderFault);
        errorOutputs.add(error);
        if (senderFault) {
          recordErrors.add(error);
        } else if (destinationFailureMessage == null) {
          destinationFailureMessage = message;
        }
      }
      log.debug(
          "SQS batch sent: {} successful, {} failed",
          response.successful().size(),
          response.failed().size());
      if (destinationFailureMessage != null) {
        errorOutputs.addAll(
            errorsFor(unsent(batches, position + 1), destinationFailureMessage, true));
        break;
      }
    }

    return new SendOutcome(
        new SimpleSinkCommand.FlushResult(successCount, flushedDataSize, errorOutputs),
        destinationFailureMessage == null
            ? null
            : new DestinationFailureException(destinationFailureMessage, null, recordErrors));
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
   * Builds a batch entry per message, identified by its position in the events. A message that
   * cannot be built or is over the size limit becomes an error instead.
   */
  private static PreparedEntries prepare(
      SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> events) {
    List<Entry> entries = new ArrayList<>();
    List<ErrorOutput> errors = new ArrayList<>();
    for (int index = 0; index < events.rawAndPreparedList().size(); index++) {
      var pair = events.rawAndPreparedList().get(index);
      try {
        SqsOutboundMessage message = pair.getRight();
        int size = message.body().getBytes(StandardCharsets.UTF_8).length;
        if (size > MAX_REQUEST_BYTES) {
          errors.add(
              new ErrorOutput(
                  pair.getLeft(),
                  "SQS message is "
                      + size
                      + " bytes, over the SQS limit of "
                      + MAX_REQUEST_BYTES
                      + " bytes"));
          continue;
        }
        SendMessageBatchRequestEntry request =
            SendMessageBatchRequestEntry.builder()
                .id(String.valueOf(index))
                .messageBody(message.body())
                .messageGroupId(message.messageGroupId())
                .messageDeduplicationId(message.deduplicationId())
                .build();
        entries.add(new Entry(pair.getLeft(), request, size));
      } catch (Exception e) {
        errors.add(
            new ErrorOutput(pair.getLeft(), "Failed to prepare SQS message: " + e.getMessage()));
      }
    }
    return new PreparedEntries(entries, errors);
  }

  /** Groups entries in order into batches of at most ten entries and 1 MiB. */
  private static List<List<Entry>> splitIntoBatches(List<Entry> entries) {
    List<List<Entry>> batches = new ArrayList<>();
    List<Entry> batch = new ArrayList<>();
    long batchBytes = 0;
    for (Entry entry : entries) {
      if (batch.size() == SqsSinkDto.MAX_BATCH_SIZE
          || batchBytes + entry.size() > MAX_REQUEST_BYTES) {
        batches.add(batch);
        batch = new ArrayList<>();
        batchBytes = 0;
      }
      batch.add(entry);
      batchBytes += entry.size();
    }
    if (!batch.isEmpty()) {
      batches.add(batch);
    }
    return batches;
  }

  private SendMessageBatchRequest request(List<Entry> batch) {
    return SendMessageBatchRequest.builder()
        .queueUrl(queueUrl)
        .entries(batch.stream().map(Entry::request).toList())
        .build();
  }

  private static Map<String, Entry> byId(List<Entry> batch) {
    return batch.stream()
        .collect(Collectors.toMap(entry -> entry.request().id(), Function.identity()));
  }

  /** The entries of the batch at {@code position} and of every batch after it. */
  private static List<Entry> unsent(List<List<Entry>> batches, int position) {
    return batches.subList(position, batches.size()).stream().flatMap(List::stream).toList();
  }

  private static List<ErrorOutput> errorsFor(
      List<Entry> entries, String message, boolean destinationFailure) {
    return entries.stream()
        .map(entry -> new ErrorOutput(entry.event(), message, destinationFailure))
        .toList();
  }

  private record Entry(RecordFleakData event, SendMessageBatchRequestEntry request, int size) {}

  private record PreparedEntries(List<Entry> entries, List<ErrorOutput> errors) {}

  /**
   * @param destinationFailure why SQS could not take records, carrying the errors of records SQS
   *     rejected on their own content, or null when it could
   */
  private record SendOutcome(
      SimpleSinkCommand.FlushResult result, DestinationFailureException destinationFailure) {}

  @Override
  public SimpleSinkCommand.FlushResult flushBounded(
      SimpleSinkCommand.PreparedInputEvents<SqsOutboundMessage> events,
      Map<String, String> metricTags,
      ExecutionHooks hooks) {
    PreparedEntries prepared = prepare(events);
    List<ErrorOutput> errors = new ArrayList<>(prepared.errors());
    long notPrepared = prepared.errors().size();
    if (prepared.entries().isEmpty()) {
      return boundedResult(0, 0, notPrepared, 0, notPrepared, 0, errors);
    }
    List<List<Entry>> batches = splitIntoBatches(prepared.entries());
    Set<String> acknowledged = new HashSet<>();
    Set<String> rejected = new HashSet<>();
    long attempted = 0;
    long bytes = 0;
    for (int position = 0; position < batches.size(); position++) {
      List<Entry> batch = batches.get(position);
      try {
        hooks.control().checkpoint();
      } catch (ExecutionStoppedException stopped) {
        throw new BoundedFlushException(
            boundedResult(
                attempted,
                acknowledged.size(),
                rejected.size() + notPrepared,
                attempted - acknowledged.size() - rejected.size(),
                notPrepared + prepared.entries().size() - attempted,
                bytes,
                errors),
            stopped);
      }
      attempted += batch.size();
      Map<String, Entry> submitted = byId(batch);
      try {
        var response = sqsClient.sendMessageBatch(request(batch));
        if (response == null)
          throw new IllegalStateException("Received null response from SQS client");
        for (var success : response.successful()) {
          if (submitted.containsKey(success.id()) && acknowledged.add(success.id()))
            bytes += submitted.get(success.id()).size();
        }
        for (var failure : response.failed()) {
          if (submitted.containsKey(failure.id())
              && !acknowledged.contains(failure.id())
              && rejected.add(failure.id()))
            errors.add(
                new ErrorOutput(
                    submitted.get(failure.id()).event(),
                    DestinationErrors.describe(SEND_FAILED, failure.code())));
        }
        for (var item : submitted.entrySet()) {
          if (!acknowledged.contains(item.getKey()) && !rejected.contains(item.getKey()))
            errors.add(
                new ErrorOutput(
                    item.getValue().event(), "SQS delivery acknowledgement unavailable"));
        }
      } catch (Exception failure) {
        String message = AwsErrors.describe(SEND_FAILED, failure);
        if (rejectsTheBatchContent(failure)) {
          rejected.addAll(submitted.keySet());
          errors.addAll(errorsFor(batch, message, false));
          continue;
        }
        for (var item : submitted.entrySet()) {
          if (!acknowledged.contains(item.getKey()) && !rejected.contains(item.getKey()))
            errors.add(new ErrorOutput(item.getValue().event(), message));
        }
        List<Entry> notSent = unsent(batches, position + 1);
        errors.addAll(errorsFor(notSent, message, false));
        return boundedResult(
            attempted,
            acknowledged.size(),
            rejected.size() + notPrepared,
            attempted - acknowledged.size() - rejected.size(),
            notPrepared + notSent.size(),
            bytes,
            errors);
      }
    }
    return boundedResult(
        attempted,
        acknowledged.size(),
        rejected.size() + notPrepared,
        attempted - acknowledged.size() - rejected.size(),
        notPrepared,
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
    try (credentials) {
      if (sqsClient != null) {
        sqsClient.close();
      }
    }
  }
}
