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
package io.fleak.zephflow.lib.commands.azureeventhubsink;

import static io.fleak.zephflow.lib.utils.JsonUtils.toJsonString;

import com.azure.core.amqp.exception.AmqpErrorCondition;
import com.azure.core.amqp.exception.AmqpException;
import com.azure.messaging.eventhubs.EventData;
import com.azure.messaging.eventhubs.EventDataBatch;
import com.azure.messaging.eventhubs.EventHubProducerClient;
import com.azure.messaging.eventhubs.models.CreateBatchOptions;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.execution.EffectOutcome;
import io.fleak.zephflow.api.execution.ExecutionHooks;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.BoundedFlushException;
import io.fleak.zephflow.lib.commands.sink.DestinationErrors;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.pathselect.PathExpression;
import io.fleak.zephflow.lib.serdes.encode.RecordEncoder;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.exception.ExceptionUtils;

/**
 * Publishes records to an Azure Event Hub using the native producer client.
 *
 * <p>Each record is serialized to bytes and wrapped in an {@link EventData}. Events are packed into
 * {@link EventDataBatch}es honoring the service's 1&nbsp;MB batch limit: when {@link
 * EventDataBatch#tryAdd} reports the batch is full, the current batch is sent and a fresh one is
 * started. When a partition-key expression is configured, events are grouped by resolved key and
 * each key is sent in its own batch (a batch carries a single partition key).
 *
 * <p>A record that fails to serialize, or is larger than a whole empty batch, is reported as an
 * {@link ErrorOutput} rather than aborting the flush. A failure from {@link
 * EventHubProducerClient#send} propagates so the caller treats the batch as a complete failure,
 * reported with its AMQP error condition.
 */
@Slf4j
public class AzureEventHubSinkFlusher implements SimpleSinkCommand.Flusher<RecordFleakData> {

  private final EventHubProducerClient producerClient;
  private final RecordEncoder recordEncoder;
  private final PathExpression partitionKeyExpression; // nullable

  private volatile boolean closed = false;

  public AzureEventHubSinkFlusher(
      @NonNull EventHubProducerClient producerClient,
      @NonNull RecordEncoder recordEncoder,
      PathExpression partitionKeyExpression) {
    this.producerClient = producerClient;
    this.recordEncoder = recordEncoder;
    this.partitionKeyExpression = partitionKeyExpression;
  }

  @Override
  public SimpleSinkCommand.FlushResult flush(
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents,
      Map<String, String> metricTags)
      throws Exception {
    return flushInternal(preparedInputEvents, null);
  }

  @Override
  public SimpleSinkCommand.FlushResult flushBounded(
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events,
      Map<String, String> tags,
      ExecutionHooks hooks)
      throws Exception {
    return flushInternal(events, hooks);
  }

  private SimpleSinkCommand.FlushResult flushInternal(
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents,
      ExecutionHooks hooks)
      throws Exception {
    if (closed) {
      throw new IllegalStateException("AzureEventHubSinkFlusher is closed");
    }

    List<RecordFleakData> events = preparedInputEvents.preparedList();
    if (events.isEmpty()) {
      return new SimpleSinkCommand.FlushResult(0, 0, List.of());
    }

    List<ErrorOutput> errorOutputs = new ArrayList<>();
    DeliveryProgress progress = hooks == null ? null : new DeliveryProgress(events.size(), hooks);
    try {
      Map<String, List<PreparedEvent>> eventsByPartitionKey =
          preparePartitionGroups(events, hooks, progress, errorOutputs);

      long deliveredSize = 0;
      int delivered = 0;
      for (Map.Entry<String, List<PreparedEvent>> group : eventsByPartitionKey.entrySet()) {
        BatchSendResult result =
            sendGroup(group.getKey(), group.getValue(), errorOutputs, progress);
        delivered += result.count();
        deliveredSize += result.size();
      }

      return progress == null
          ? new SimpleSinkCommand.FlushResult(delivered, deliveredSize, errorOutputs)
          : progress.result(errorOutputs);
    } catch (Exception failure) {
      if (progress != null) throw new BoundedFlushException(progress.result(errorOutputs), failure);
      throw failure;
    }
  }

  private Map<String, List<PreparedEvent>> preparePartitionGroups(
      List<RecordFleakData> events,
      ExecutionHooks hooks,
      DeliveryProgress progress,
      List<ErrorOutput> errorOutputs) {
    Map<String, List<PreparedEvent>> eventsByPartitionKey = new LinkedHashMap<>();
    for (RecordFleakData event : events) {
      if (hooks != null) hooks.control().checkpoint();
      try {
        byte[] value = serializeValue(event);
        if (value == null) {
          if (progress != null) {
            progress.rejected++;
            errorOutputs.add(new ErrorOutput(event, "Serializer produced no record"));
          }
          continue;
        }
        String partitionKey = resolvePartitionKey(event);
        eventsByPartitionKey
            .computeIfAbsent(partitionKey, k -> new ArrayList<>())
            .add(new PreparedEvent(event, new EventData(value), value.length));
      } catch (Exception failure) {
        if (progress == null)
          log.error("Failed to serialize event for Event Hub: {}", toJsonString(event), failure);
        else progress.rejected++;
        errorOutputs.add(new ErrorOutput(event, failure.getMessage()));
      }
    }
    return eventsByPartitionKey;
  }

  /** Sends one partition-key group, rolling into a new batch whenever the current one fills up. */
  private BatchSendResult sendGroup(
      String partitionKey,
      List<PreparedEvent> groupEvents,
      List<ErrorOutput> errorOutputs,
      DeliveryProgress progress) {
    int deliveredCount = 0;
    long deliveredSize = 0;

    EventDataBatch batch = newBatch(partitionKey);
    int batchCount = 0;
    long batchSize = 0;

    for (PreparedEvent prepared : groupEvents) {
      if (batch.tryAdd(prepared.eventData())) {
        batchCount++;
        batchSize += prepared.size();
        continue;
      }
      // tryAdd failed: either the batch is full, or the single event is too large for an empty one.
      if (batch.getCount() == 0) {
        if (progress != null) progress.rejected++;
        errorOutputs.add(
            new ErrorOutput(
                prepared.raw(), "event exceeds the maximum Event Hub batch size and was dropped"));
        continue;
      }
      sendBatch(batch, batchCount, batchSize, progress);
      deliveredCount += batchCount;
      deliveredSize += batchSize;

      batch = newBatch(partitionKey);
      batchCount = 0;
      batchSize = 0;
      if (batch.tryAdd(prepared.eventData())) {
        batchCount++;
        batchSize += prepared.size();
      } else {
        if (progress != null) progress.rejected++;
        errorOutputs.add(
            new ErrorOutput(
                prepared.raw(), "event exceeds the maximum Event Hub batch size and was dropped"));
      }
    }

    if (batch.getCount() > 0) {
      sendBatch(batch, batchCount, batchSize, progress);
      deliveredCount += batchCount;
      deliveredSize += batchSize;
    }
    return new BatchSendResult(deliveredCount, deliveredSize);
  }

  private void sendBatch(EventDataBatch batch, int count, long bytes, DeliveryProgress progress) {
    if (progress != null) {
      progress.hooks.control().checkpoint();
      progress.attempted += count;
    }
    producerClient.send(batch);
    if (progress != null) {
      progress.acknowledged += count;
      progress.bytes += bytes;
    }
  }

  private static final class DeliveryProgress {
    final int total;
    final ExecutionHooks hooks;
    int attempted;
    int acknowledged;
    int rejected;
    long bytes;

    DeliveryProgress(int total, ExecutionHooks hooks) {
      this.total = total;
      this.hooks = hooks;
    }

    SimpleSinkCommand.FlushResult result(List<ErrorOutput> errors) {
      EffectOutcome outcome =
          EffectOutcome.counted(
              (long) attempted,
              (long) acknowledged,
              (long) rejected,
              (long) attempted - acknowledged,
              (long) total - attempted,
              "event_hub_send_ack");
      return new SimpleSinkCommand.FlushResult(acknowledged, bytes, errors, outcome);
    }
  }

  /** The AMQP error condition of a failed send, never the client's text, which names the hub. */
  @Override
  public String describeFailure(Throwable failure) {
    AmqpException amqpFailure = ExceptionUtils.throwableOfType(failure, AmqpException.class);
    if (amqpFailure == null) {
      return SimpleSinkCommand.Flusher.super.describeFailure(failure);
    }
    AmqpErrorCondition condition = amqpFailure.getErrorCondition();
    return DestinationErrors.describe(
        "Event Hubs send failed", condition == null ? null : condition.getErrorCondition());
  }

  private EventDataBatch newBatch(String partitionKey) {
    if (partitionKey == null) {
      return producerClient.createBatch();
    }
    return producerClient.createBatch(new CreateBatchOptions().setPartitionKey(partitionKey));
  }

  private byte[] serializeValue(RecordFleakData event) throws Exception {
    byte[] value = recordEncoder.encode(event);
    return (value == null || value.length == 0) ? null : value;
  }

  private String resolvePartitionKey(RecordFleakData event) {
    if (partitionKeyExpression == null) {
      return null;
    }
    return partitionKeyExpression.getStringValueFromEventOrDefault(event, null);
  }

  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    producerClient.close();
    log.info("AzureEventHubSinkFlusher closed successfully");
  }

  private record PreparedEvent(RecordFleakData raw, EventData eventData, int size) {}

  private record BatchSendResult(int count, long size) {}
}
