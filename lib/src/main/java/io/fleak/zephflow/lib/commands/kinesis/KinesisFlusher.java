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
import io.fleak.zephflow.lib.pathselect.PathExpression;
import io.fleak.zephflow.lib.serdes.encode.RecordEncoder;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.kinesis.model.InvalidArgumentException;
import software.amazon.awssdk.services.kinesis.model.PutRecordsRequest;
import software.amazon.awssdk.services.kinesis.model.PutRecordsRequestEntry;
import software.amazon.awssdk.services.kinesis.model.PutRecordsResponse;
import software.amazon.awssdk.services.kinesis.model.PutRecordsResultEntry;
import software.amazon.awssdk.services.kinesis.model.ValidationException;

@Slf4j
public class KinesisFlusher implements SimpleSinkCommand.Flusher<RecordFleakData> {
  private static final String PUT_FAILED = "Kinesis put failed";

  final KinesisClient kinesisClient;
  private final AwsCredentialsSource credentials;
  final String streamName;
  final PathExpression partitionKeyPathExpression;
  final RecordEncoder recordEncoder;

  public KinesisFlusher(
      KinesisClient kinesisClient,
      AwsCredentialsSource credentials,
      String streamName,
      @Nullable PathExpression partitionKeyPathExpression,
      RecordEncoder recordEncoder) {
    this.kinesisClient = kinesisClient;
    this.credentials = credentials;
    this.streamName = streamName;
    this.partitionKeyPathExpression = partitionKeyPathExpression;
    this.recordEncoder = recordEncoder;
  }

  @Override
  public SimpleSinkCommand.FlushResult flush(
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents,
      Map<String, String> metricTags) {
    return send(preparedInputEvents).result();
  }

  /**
   * Throws when Kinesis could not take the records: a failed call, or any entry it failed. Every
   * entry error code Kinesis returns (shard throughput, internal failure, KMS throttling or access)
   * is about the stream, not the record. Kinesis rejects a whole call as invalid ({@link
   * InvalidArgumentException}, {@link ValidationException}) for one record over a limit, such as
   * its size or partition key length; the records are then sent one per call so only that record
   * comes back as an error result, as do records that fail encoding.
   */
  @Override
  public SimpleSinkCommand.FlushResult flushNow(
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents,
      Map<String, String> metricTags)
      throws Exception {
    SendOutcome outcome = send(preparedInputEvents);
    if (outcome.destinationFailure() != null) {
      throw outcome.destinationFailure();
    }
    if (outcome.requestRejected() && preparedInputEvents.preparedList().size() > 1) {
      return SimpleSinkCommand.flushEachAlone(preparedInputEvents, this, metricTags);
    }
    return outcome.result();
  }

  private SendOutcome send(
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents) {
    log.debug(
        "Kinesis flushing started for {}, list {}",
        streamName,
        preparedInputEvents.preparedList().size());
    List<PutRecordsRequestEntry> records = new ArrayList<>();
    List<RecordFleakData> submitted = new ArrayList<>();
    List<ErrorOutput> errorOutputs = new ArrayList<>();
    List<Integer> recordSizes = new ArrayList<>();

    for (Pair<RecordFleakData, RecordFleakData> pair : preparedInputEvents.rawAndPreparedList()) {
      try {
        RecordFleakData recordFleakData = pair.getRight();
        byte[] value = recordEncoder.encode(recordFleakData);
        if (value == null) {
          throw new IllegalArgumentException(
              String.format("JSON serialization resulted in null for record %s", pair.getRight()));
        }
        String partitionKey =
            partitionKeyPathExpression == null
                ? UUID.randomUUID().toString()
                : partitionKeyPathExpression.getStringValueFromEventOrDefault(
                    pair.getRight(), UUID.randomUUID().toString());

        PutRecordsRequestEntry entry =
            PutRecordsRequestEntry.builder()
                .partitionKey(partitionKey)
                .data(SdkBytes.fromByteArray(value))
                .build();
        records.add(entry);
        submitted.add(pair.getLeft());
        recordSizes.add(value.length);
      } catch (Exception e) {
        errorOutputs.add(
            new ErrorOutput(pair.getLeft(), "Failed to process record: " + e.getMessage()));
      }
    }
    List<ErrorOutput> recordErrors = List.copyOf(errorOutputs);

    if (records.isEmpty()) {
      return new SendOutcome(new SimpleSinkCommand.FlushResult(0, 0, errorOutputs), null, false);
    }

    PutRecordsRequest putRecordsRequest =
        PutRecordsRequest.builder().streamName(streamName).records(records).build();

    PutRecordsResponse putRecordsResponse;
    try {
      putRecordsResponse = kinesisClient.putRecords(putRecordsRequest);
      if (putRecordsResponse == null) {
        throw new IllegalStateException("Received null response from Kinesis client");
      }
    } catch (Exception e) {
      boolean invalidRequest =
          e instanceof InvalidArgumentException || e instanceof ValidationException;
      String message = AwsErrors.describe(PUT_FAILED, e);
      errorOutputs.addAll(
          submitted.stream()
              .map(record -> new ErrorOutput(record, message, !invalidRequest))
              .toList());
      if (invalidRequest) {
        return new SendOutcome(new SimpleSinkCommand.FlushResult(0, 0, errorOutputs), null, true);
      }
      return new SendOutcome(
          new SimpleSinkCommand.FlushResult(0, 0, errorOutputs),
          new DestinationFailureException(message, e, recordErrors),
          false);
    }

    int successCount = 0;
    long flushedDataSize = 0;
    DestinationFailureException destinationFailure = null;
    for (int i = 0; i < submitted.size(); i++) {
      PutRecordsResultEntry entry =
          i < putRecordsResponse.records().size() ? putRecordsResponse.records().get(i) : null;
      if (entry != null && entry.errorCode() == null) {
        successCount++;
        flushedDataSize += recordSizes.get(i);
        continue;
      }
      String message =
          entry == null
              ? "Kinesis returned no result for the record"
              : DestinationErrors.describe(PUT_FAILED, entry.errorCode());
      errorOutputs.add(ErrorOutput.undelivered(submitted.get(i), message));
      if (destinationFailure == null) {
        destinationFailure = new DestinationFailureException(message, null, recordErrors);
      }
    }

    return new SendOutcome(
        new SimpleSinkCommand.FlushResult(successCount, flushedDataSize, errorOutputs),
        destinationFailure,
        false);
  }

  /**
   * @param destinationFailure why Kinesis could not take records, carrying the errors of records
   *     that fail on their own content, or null when it could
   * @param requestRejected whether Kinesis rejected the whole call as invalid
   */
  private record SendOutcome(
      SimpleSinkCommand.FlushResult result,
      DestinationFailureException destinationFailure,
      boolean requestRejected) {}

  @Override
  public SimpleSinkCommand.FlushResult flushBounded(
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events,
      Map<String, String> metricTags,
      ExecutionHooks hooks) {
    List<PutRecordsRequestEntry> entries = new ArrayList<>();
    List<RecordFleakData> submitted = new ArrayList<>();
    List<Integer> sizes = new ArrayList<>();
    List<ErrorOutput> errors = new ArrayList<>();
    for (var pair : events.rawAndPreparedList()) {
      try {
        byte[] value = recordEncoder.encode(pair.getRight());
        if (value == null)
          throw new IllegalArgumentException("Serialization produced no record bytes");
        String key =
            partitionKeyPathExpression == null
                ? UUID.randomUUID().toString()
                : partitionKeyPathExpression.getStringValueFromEventOrDefault(
                    pair.getRight(), UUID.randomUUID().toString());
        var entry =
            PutRecordsRequestEntry.builder()
                .partitionKey(key)
                .data(SdkBytes.fromByteArray(value))
                .build();
        entries.add(entry);
        submitted.add(pair.getLeft());
        sizes.add(value.length);
      } catch (Exception failure) {
        errors.add(
            new ErrorOutput(pair.getLeft(), "Failed to process record: " + failure.getMessage()));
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
    int acknowledged = 0, rejected = 0, observed = 0;
    long bytes = 0;
    try {
      var response =
          kinesisClient.putRecords(
              PutRecordsRequest.builder().streamName(streamName).records(entries).build());
      if (response == null)
        throw new IllegalStateException("Received null response from Kinesis client");
      for (int index = 0; index < Math.min(response.records().size(), submitted.size()); index++) {
        var receipt = response.records().get(index);
        if (receipt != null && StringUtils.isNotBlank(receipt.errorCode())) {
          rejected++;
          errors.add(
              new ErrorOutput(
                  submitted.get(index),
                  DestinationErrors.describe(PUT_FAILED, receipt.errorCode())));
        } else if (receipt != null
            && StringUtils.isNotBlank(receipt.sequenceNumber())
            && StringUtils.isNotBlank(receipt.shardId())) {
          acknowledged++;
          bytes += sizes.get(index);
        } else {
          errors.add(
              new ErrorOutput(
                  submitted.get(index), "Kinesis delivery acknowledgement unavailable"));
        }
        observed++;
      }
      for (int index = observed; index < submitted.size(); index++)
        errors.add(
            new ErrorOutput(submitted.get(index), "Kinesis delivery acknowledgement unavailable"));
    } catch (Exception failure) {
      String message = AwsErrors.describe(PUT_FAILED, failure);
      for (int index = observed; index < submitted.size(); index++)
        errors.add(new ErrorOutput(submitted.get(index), message));
    }
    return boundedResult(
        entries.size(),
        acknowledged,
        rejected + notAttempted,
        entries.size() - acknowledged - rejected,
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
            "kinesis_put_records_receipt",
            delivery));
  }

  @Override
  public void close() {
    try (credentials) {
      kinesisClient.close();
    }
  }
}
