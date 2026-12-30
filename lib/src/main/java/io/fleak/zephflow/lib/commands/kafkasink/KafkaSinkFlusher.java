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
package io.fleak.zephflow.lib.commands.kafkasink;

import static io.fleak.zephflow.lib.utils.JsonUtils.toJsonString;

import io.fleak.zephflow.api.CommitBarrierSink.RejectedWrite;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider.NoopMetricClientProvider.NoopFleakCounter;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.ConnectionFailureClassifier;
import io.fleak.zephflow.lib.commands.sink.DestinationErrors;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.pathselect.PathExpression;
import io.fleak.zephflow.lib.serdes.encode.RecordEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.protocol.Errors;

/**
 * Kafka sink flusher with two delivery modes. In <b>synchronous</b> mode (the default, {@code
 * deliveryMode: WAIT_FOR_ACK}; always used by store-and-forward) it sends the batch, flushes the
 * producer, and waits for every broker acknowledgement before returning, because the source
 * checkpoint advances as soon as the flush returns. With store-and-forward it additionally
 * <b>throws</b> a classified connectivity failure so {@link SimpleSinkCommand} can buffer the batch
 * locally and replay it once the broker is reachable again. In <b>fire-and-forget</b> mode ({@code
 * deliveryMode: FIRE_AND_FORGET}) it returns as soon as records are in the producer's client-side
 * buffer and reports delivery via async callbacks. In <b>deferred-confirmation</b> mode ({@code
 * WAIT_FOR_ACK} under a source that calls the commit barrier) it sends like fire-and-forget and
 * {@link #awaitDeliveryConfirmation} waits for the acks before the source commits; records the
 * broker rejected for what they hold are then reported by {@link #takeRejectedWrites}.
 */
@Slf4j
public class KafkaSinkFlusher implements SimpleSinkCommand.Flusher<RecordFleakData> {
  private static final String NO_RECORD_ERROR = "Serializer produced no record";
  // Set by the Kafka producer's Sender on the records batched with an invalid one.
  private static final String SHARED_BATCH_WITH_INVALID_RECORD_MESSAGE =
      "Failed to append record because it was part of a batch which had one more more invalid records";
  private static final String SEND_FAILED = "Kafka send failed";
  private static final String BATCHED_WITH_INVALID_RECORD =
      "Kafka send failed: the record was batched with an invalid record";

  private final KafkaProducer<byte[], byte[]> producer;
  private final String topic;
  private final RecordEncoder recordEncoder;
  private final PathExpression partitionKeyExpression;
  private final FleakCounter asyncDeliveredCountCounter;
  private final FleakCounter asyncDeliveredSizeCounter;
  private final FleakCounter asyncErrorCounter;

  private final boolean synchronousDelivery;
  private final boolean deferredConfirmation;
  private final ConnectionFailureClassifier connectionFailureClassifier;
  private final AtomicReference<Exception> undeliveredFailure = new AtomicReference<>();
  private final Queue<RejectedWrite> rejectedWrites = new ConcurrentLinkedQueue<>();
  // Neither acknowledged, returned as failed nor rejected for what they hold
  private final AtomicLong unsettledSends = new AtomicLong();
  private volatile List<RecordFleakData> writeInput;

  // Mid-batch connectivity failures are rethrown only when store-and-forward can buffer and
  // replay the whole batch; without that, records whose acks already succeeded would be
  // misreported as failed.
  private final boolean bufferBatchOnConnectivityFailure;

  private final StalledSendReporter stalledSends;

  private volatile boolean closed = false;

  public KafkaSinkFlusher(
      @NonNull KafkaProducer<byte[], byte[]> producer,
      @NonNull String topic,
      @NonNull RecordEncoder recordEncoder,
      PathExpression partitionKeyExpression, // This one can stay nullable
      @NonNull FleakCounter asyncDeliveredCountCounter,
      @NonNull FleakCounter asyncDeliveredSizeCounter,
      @NonNull FleakCounter asyncErrorCounter) {
    this(
        producer,
        topic,
        recordEncoder,
        partitionKeyExpression,
        asyncDeliveredCountCounter,
        asyncDeliveredSizeCounter,
        asyncErrorCounter,
        false,
        false,
        null,
        false);
  }

  KafkaSinkFlusher(
      @NonNull KafkaProducer<byte[], byte[]> producer,
      @NonNull String topic,
      @NonNull RecordEncoder recordEncoder,
      PathExpression partitionKeyExpression,
      @NonNull FleakCounter asyncDeliveredCountCounter,
      @NonNull FleakCounter asyncDeliveredSizeCounter,
      @NonNull FleakCounter asyncErrorCounter,
      boolean synchronousDelivery,
      boolean deferredConfirmation,
      ConnectionFailureClassifier connectionFailureClassifier,
      boolean bufferBatchOnConnectivityFailure) {
    this(
        producer,
        topic,
        recordEncoder,
        partitionKeyExpression,
        asyncDeliveredCountCounter,
        asyncDeliveredSizeCounter,
        asyncErrorCounter,
        synchronousDelivery,
        deferredConfirmation,
        connectionFailureClassifier,
        bufferBatchOnConnectivityFailure,
        new StalledSendReporter(topic, new NoopFleakCounter(), System::nanoTime));
  }

  public KafkaSinkFlusher(
      @NonNull KafkaProducer<byte[], byte[]> producer,
      @NonNull String topic,
      @NonNull RecordEncoder recordEncoder,
      PathExpression partitionKeyExpression,
      @NonNull FleakCounter asyncDeliveredCountCounter,
      @NonNull FleakCounter asyncDeliveredSizeCounter,
      @NonNull FleakCounter asyncErrorCounter,
      boolean synchronousDelivery,
      boolean deferredConfirmation,
      ConnectionFailureClassifier connectionFailureClassifier,
      boolean bufferBatchOnConnectivityFailure,
      StalledSendReporter stalledSends) {
    this.producer = producer;
    this.topic = topic;
    this.recordEncoder = recordEncoder;
    this.partitionKeyExpression = partitionKeyExpression;
    this.asyncDeliveredCountCounter = asyncDeliveredCountCounter;
    this.asyncDeliveredSizeCounter = asyncDeliveredSizeCounter;
    this.asyncErrorCounter = asyncErrorCounter;
    this.synchronousDelivery = synchronousDelivery;
    this.deferredConfirmation = deferredConfirmation;
    this.connectionFailureClassifier = connectionFailureClassifier;
    this.bufferBatchOnConnectivityFailure = bufferBatchOnConnectivityFailure;
    this.stalledSends = stalledSends;
  }

  @Override
  public SimpleSinkCommand.FlushResult flush(
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents,
      Map<String, String> metricTags)
      throws Exception {

    if (closed) {
      throw new IllegalStateException("KafkaSinkFlusher is closed");
    }

    List<RecordFleakData> events = preparedInputEvents.preparedList();
    if (events.isEmpty()) {
      return new SimpleSinkCommand.FlushResult(0, 0, List.of());
    }

    if (synchronousDelivery) {
      return flushSynchronously(events, metricTags);
    }
    return deferredConfirmation
        ? flushDeferringConfirmation(events, metricTags)
        : flushFireAndForget(events, metricTags);
  }

  private SimpleSinkCommand.FlushResult flushDeferringConfirmation(
      List<RecordFleakData> events, Map<String, String> metricTags) {
    stalledSends.started();
    try {
      ensureBrokerReachable();
    } catch (RuntimeException e) {
      holdCommitUnlessPermanent(e);
      throw e;
    } finally {
      stalledSends.ended();
    }

    List<ErrorOutput> errorOutputs = new ArrayList<>();
    int sentCount = 0;
    for (RecordFleakData event : events) {
      byte[] eventValue;
      byte[] eventKey;
      try {
        eventValue = serializeValue(event);
        eventKey = keyBytes(event);
      } catch (Exception e) {
        errorOutputs.add(new ErrorOutput(event, e.getMessage()));
        continue;
      }
      if (eventValue == null) {
        errorOutputs.add(new ErrorOutput(event, NO_RECORD_ERROR));
        continue;
      }
      PendingAck ack = new PendingAck(event, eventValue.length, metricTags, writeInput);
      stalledSends.started();
      unsettledSends.incrementAndGet();
      try {
        producer.send(new ProducerRecord<>(topic, eventKey, eventValue), ack);
        Exception rejection = ack.rejectionDuringSend();
        if (rejection != null) {
          unsettledSends.decrementAndGet();
          holdCommitUnlessPermanent(rejection);
          errorOutputs.add(failedSend(event, rejection));
          continue;
        }
        sentCount++;
      } catch (Exception e) {
        ack.endWait();
        unsettledSends.decrementAndGet();
        holdCommitUnlessPermanent(e);
        errorOutputs.add(failedSend(event, e));
      }
    }
    return new SimpleSinkCommand.FlushResult(sentCount, 0, errorOutputs);
  }

  /**
   * Keeps the source from committing past a record that failed for any reason other than the record
   * itself: such a failure may go away, so the record is sent again after the run is retried.
   */
  private void holdCommitUnlessPermanent(Exception failure) {
    if (!isPermanentRecordFailure(failure)) {
      undeliveredFailure.compareAndSet(null, failure);
    }
  }

  /** Failures caused by the record itself, which no retry can fix. */
  private static boolean isPermanentRecordFailure(Throwable failure) {
    return failure instanceof RecordTooLargeException
        || failure instanceof RecordBatchTooLargeException
        || failure instanceof InvalidRecordException
        || isSharedBatchWithInvalidRecord(failure);
  }

  /**
   * The broker rejects a whole batch for one invalid record and fails its other records with a
   * plain KafkaException; sending them again in the same batch would fail the same way on every
   * retry.
   */
  private static boolean isSharedBatchWithInvalidRecord(Throwable failure) {
    return failure.getClass() == KafkaException.class
        && failure.getMessage() != null
        && failure.getMessage().startsWith(SHARED_BATCH_WITH_INVALID_RECORD_MESSAGE);
  }

  private static ErrorOutput failedSend(RecordFleakData event, Throwable failure) {
    return new ErrorOutput(event, sendFailed(failure), !isPermanentRecordFailure(failure));
  }

  /** The Kafka error name of a send or ack failure, never the producer's message. */
  private static String sendFailed(Throwable failure) {
    Throwable cause =
        failure instanceof ExecutionException && failure.getCause() != null
            ? failure.getCause()
            : failure;
    if (isSharedBatchWithInvalidRecord(cause)) {
      return BATCHED_WITH_INVALID_RECORD;
    }
    return DestinationErrors.describe(SEND_FAILED, errorCode(cause));
  }

  /** The Kafka error name, or null for a failure Kafka has no error for. */
  private static String errorCode(Throwable failure) {
    Errors error = Errors.forException(failure);
    if (error == Errors.UNKNOWN_SERVER_ERROR && !(failure instanceof UnknownServerException)) {
      return null;
    }
    return error.name();
  }

  /**
   * Waits for every deferred send. A failure other than a permanent per-record one means a record
   * may be lost, so it is thrown to keep the source from committing; permanent per-record failures
   * were already counted as sink errors.
   */
  @Override
  public void awaitDeliveryConfirmation() {
    if (!deferredConfirmation) {
      return;
    }
    producer.flush();
    Exception failure = undeliveredFailure.getAndSet(null);
    if (failure != null) {
      throw new IllegalStateException(
          DestinationErrors.describe(
              "Kafka did not acknowledge every record sent", errorCode(failure)),
          failure);
    }
  }

  @Override
  public void attributeWritesTo(List<RecordFleakData> input) {
    writeInput = input;
  }

  @Override
  public List<RejectedWrite> takeRejectedWrites() {
    List<RejectedWrite> taken = new ArrayList<>();
    RejectedWrite write;
    while ((write = rejectedWrites.poll()) != null) {
      taken.add(write);
    }
    return taken;
  }

  @Override
  public long undeliveredWrites() {
    return unsettledSends.get() + rejectedWrites.size();
  }

  private SimpleSinkCommand.FlushResult flushFireAndForget(
      List<RecordFleakData> events, Map<String, String> metricTags) {
    List<ErrorOutput> errorOutputs = new ArrayList<>();
    int sentCount = 0;

    for (RecordFleakData event : events) {
      byte[] eventValue;
      byte[] keyBytesValue;
      try {
        eventValue = serializeValue(event);
        if (eventValue == null) {
          errorOutputs.add(new ErrorOutput(event, NO_RECORD_ERROR));
          continue;
        }
        keyBytesValue = keyBytes(event);
      } catch (Exception e) {
        log.error("Failed to encode Kafka record for event: {}", toJsonString(event), e);
        errorOutputs.add(new ErrorOutput(event, e.getMessage()));
        continue;
      }
      try {
        producer.send(
            new ProducerRecord<>(topic, keyBytesValue, eventValue),
            (metadata, exception) -> {
              if (exception != null) {
                log.error(
                    "Kafka producer failed to send event: {}", toJsonString(event), exception);
                asyncErrorCounter.increase(metricTags);
                return;
              }
              asyncDeliveredCountCounter.increase(metricTags);
              asyncDeliveredSizeCounter.increase(eventValue.length, metricTags);
            });
        sentCount++;
      } catch (Exception e) {
        log.error("Failed to send Kafka record for event: {}", toJsonString(event), e);
        errorOutputs.add(failedSend(event, e));
      }
    }
    return new SimpleSinkCommand.FlushResult(sentCount, 0, errorOutputs);
  }

  /**
   * Sends the batch and waits for acks. A connectivity failure is rethrown so the whole batch is
   * buffered by store-and-forward; a permanent per-record failure stays an {@link ErrorOutput}.
   */
  private SimpleSinkCommand.FlushResult flushSynchronously(
      List<RecordFleakData> events, Map<String, String> metricTags) throws Exception {
    // One bounded metadata probe up front. If the broker is unreachable it throws a connectivity
    // failure after a single wait, buffering the whole batch at once. Without it, on a cold start
    // each send() below would separately block max.block.ms waiting for metadata (N x the cost).
    ensureBrokerReachable();
    return sendAndAwaitAcks(
        events,
        metricTags,
        failure -> {
          if (bufferBatchOnConnectivityFailure) {
            rethrowIfConnectivity(failure, sendFailed(failure));
          }
        });
  }

  /**
   * Sends and waits for the acks in every delivery mode, so the store keeps the records until a
   * broker has them. Throws when Kafka could not take a record for any reason other than the record
   * itself: an unreachable broker, a delivery timeout, a broker error. Records Kafka rejects for
   * their content (too large, invalid) and records that fail encoding come back as error results.
   * Records Kafka failed only because they were batched with an invalid one are sent once more, now
   * without it.
   */
  @Override
  public SimpleSinkCommand.FlushResult flushNow(
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> preparedInputEvents,
      Map<String, String> metricTags)
      throws Exception {
    if (closed) {
      throw new IllegalStateException("KafkaSinkFlusher is closed");
    }
    List<RecordFleakData> events = preparedInputEvents.preparedList();
    if (events.isEmpty()) {
      return new SimpleSinkCommand.FlushResult(0, 0, List.of());
    }
    stalledSends.started();
    try {
      return sendUntilStored(events, metricTags);
    } finally {
      stalledSends.ended();
    }
  }

  private SimpleSinkCommand.FlushResult sendUntilStored(
      List<RecordFleakData> events, Map<String, String> metricTags) throws InterruptedException {
    ensureBrokerReachable();
    Consumer<Throwable> throwUnlessAboutTheRecord =
        failure -> {
          if (!isPermanentRecordFailure(failure)) {
            throw new DestinationFailureException(sendFailed(failure), failure, List.of());
          }
        };
    SimpleSinkCommand.FlushResult result =
        sendAndAwaitAcks(events, metricTags, throwUnlessAboutTheRecord);
    Map<Boolean, List<ErrorOutput>> errorsByInvalidNeighbor =
        result.errorOutputList().stream()
            .collect(
                Collectors.partitioningBy(
                    error -> BATCHED_WITH_INVALID_RECORD.equals(error.errorMessage())));
    List<RecordFleakData> batchedWithInvalidRecord =
        errorsByInvalidNeighbor.get(true).stream().map(ErrorOutput::inputEvent).toList();
    if (batchedWithInvalidRecord.isEmpty()) {
      return result;
    }
    SimpleSinkCommand.FlushResult resent =
        sendAndAwaitAcks(batchedWithInvalidRecord, metricTags, throwUnlessAboutTheRecord);
    List<ErrorOutput> errors = new ArrayList<>(errorsByInvalidNeighbor.get(false));
    errors.addAll(resent.errorOutputList());
    return new SimpleSinkCommand.FlushResult(
        result.successCount() + resent.successCount(),
        result.flushedDataSize() + resent.flushedDataSize(),
        errors);
  }

  /**
   * @param onSendFailure called with each send or ack failure before it becomes an error result; it
   *     may throw to fail the whole flush instead, which stops further sends and is rethrown once
   *     the acks of the records already sent are counted
   */
  private SimpleSinkCommand.FlushResult sendAndAwaitAcks(
      List<RecordFleakData> events,
      Map<String, String> metricTags,
      Consumer<Throwable> onSendFailure)
      throws InterruptedException {
    List<ErrorOutput> errorOutputs = new ArrayList<>();
    List<Inflight> inflight = new ArrayList<>();
    RuntimeException flushFailure = null;

    for (RecordFleakData event : events) {
      byte[] eventValue;
      byte[] eventKey;
      try {
        eventValue = serializeValue(event);
        eventKey = keyBytes(event);
      } catch (Exception e) {
        errorOutputs.add(new ErrorOutput(event, e.getMessage()));
        continue;
      }
      if (eventValue == null) {
        errorOutputs.add(new ErrorOutput(event, NO_RECORD_ERROR));
        continue;
      }
      try {
        Future<RecordMetadata> future =
            producer.send(new ProducerRecord<>(topic, eventKey, eventValue));
        inflight.add(new Inflight(event, eventValue.length, future));
      } catch (Exception e) {
        flushFailure = firstFlushFailure(flushFailure, e, onSendFailure);
        if (flushFailure != null) {
          break;
        }
        errorOutputs.add(failedSend(event, e));
      }
    }

    producer.flush(); // ensure every send has been attempted before we wait on the acks

    long deliveredSize = 0;
    int delivered = 0;
    for (Inflight item : inflight) {
      try {
        item.future.get();
        delivered++;
        deliveredSize += item.size;
        asyncDeliveredCountCounter.increase(metricTags);
        asyncDeliveredSizeCounter.increase(item.size, metricTags);
      } catch (ExecutionException e) {
        flushFailure = firstFlushFailure(flushFailure, e.getCause(), onSendFailure);
        errorOutputs.add(failedSend(item.event, e.getCause()));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw e;
      }
    }
    if (flushFailure != null) {
      throw flushFailure;
    }
    return new SimpleSinkCommand.FlushResult(delivered, deliveredSize, errorOutputs);
  }

  private static RuntimeException firstFlushFailure(
      RuntimeException earlier, Throwable sendFailure, Consumer<Throwable> onSendFailure) {
    if (earlier != null) {
      return earlier;
    }
    try {
      onSendFailure.accept(sendFailure);
      return null;
    } catch (RuntimeException flushFailure) {
      return flushFailure;
    }
  }

  /**
   * Single bounded check that the broker is reachable (metadata for the topic is obtainable). If it
   * is not, throw the connectivity failure so the caller buffers the whole batch after one wait
   * rather than paying {@code max.block.ms} on every per-record {@code send()}.
   */
  private void ensureBrokerReachable() {
    try {
      List<PartitionInfo> partitions = producer.partitionsFor(topic);
      if (partitions == null || partitions.isEmpty()) {
        throw new org.apache.kafka.common.errors.TimeoutException(
            "No partition metadata available for topic " + topic);
      }
    } catch (Exception e) {
      rethrowIfConnectivity(
          e, DestinationErrors.describe("Kafka broker could not be reached", errorCode(e)));
      // Not a connectivity failure: let the per-record send loop surface it as needed.
    }
  }

  /**
   * Throws a connectivity failure as a {@link DestinationFailureException} with {@code message},
   * which names the Kafka error and never the client's text; the failure stays its cause, so the
   * store still classifies it.
   */
  private void rethrowIfConnectivity(Throwable failure, String message) {
    if (connectionFailureClassifier != null
        && connectionFailureClassifier.isConnectionFailure(failure)) {
      throw new DestinationFailureException(message, failure, List.of());
    }
  }

  private byte[] serializeValue(RecordFleakData event) throws Exception {
    byte[] eventValue = recordEncoder.encode(event);
    return (eventValue == null || eventValue.length == 0) ? null : eventValue;
  }

  private byte[] keyBytes(RecordFleakData event) {
    if (partitionKeyExpression == null) {
      return null;
    }
    String keyValue = partitionKeyExpression.getStringValueFromEventOrDefault(event, null);
    return keyValue == null ? null : keyValue.getBytes(StandardCharsets.UTF_8);
  }

  private boolean bounded;

  @Override
  public SimpleSinkCommand.FlushResult flushBounded(
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> input,
      Map<String, String> tags,
      io.fleak.zephflow.api.execution.ExecutionHooks hooks) {
    bounded = true;
    if (closed) throw new IllegalStateException("KafkaSinkFlusher is closed");
    int acknowledged = 0;
    int attempted = 0;
    int rejected = 0;
    long bytes = 0;
    List<ErrorOutput> errors = new ArrayList<>();
    boolean interrupted = false;
    Throwable stopped = null;
    try {
      for (RecordFleakData event : input.preparedList()) {
        hooks.control().checkpoint();
        byte[] value;
        byte[] key;
        try {
          value = serializeValue(event);
          key = keyBytes(event);
          if (value == null) {
            rejected++;
            errors.add(new ErrorOutput(event, NO_RECORD_ERROR));
            continue;
          }
        } catch (Exception failure) {
          rejected++;
          errors.add(new ErrorOutput(event, failure.getMessage()));
          continue;
        }
        attempted++;
        try {
          Future<RecordMetadata> future = producer.send(new ProducerRecord<>(topic, key, value));
          while (true) {
            try {
              future.get();
              break;
            } catch (InterruptedException interruption) {
              interrupted = true;
            }
          }
          acknowledged++;
          bytes += value.length;
          asyncDeliveredCountCounter.increase(tags);
          asyncDeliveredSizeCounter.increase(value.length, tags);
        } catch (Exception failure) {
          errors.add(new ErrorOutput(event, sendFailed(failure)));
        }
      }
    } catch (io.fleak.zephflow.api.execution.ExecutionStoppedException failure) {
      stopped = failure;
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
    var outcome =
        io.fleak.zephflow.api.execution.EffectOutcome.counted(
            (long) attempted,
            (long) acknowledged,
            (long) rejected,
            (long) attempted - acknowledged,
            (long) input.preparedList().size() - attempted,
            "broker_ack");
    var result = new SimpleSinkCommand.FlushResult(acknowledged, bytes, errors, outcome);
    if (stopped != null)
      throw new io.fleak.zephflow.lib.commands.sink.BoundedFlushException(result, stopped);
    return result;
  }

  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    stalledSends.close();
    // Bound shutdown: a wedged producer (e.g. broker unreachable) must not hang terminate()
    // indefinitely while it retries to flush undelivered records.
    if (bounded) producer.close();
    else producer.close(Duration.ofSeconds(10));
    log.info("KafkaSinkFlusher closed successfully");
  }

  /**
   * A failure that completes the send before {@code send()} returns is the caller's to report as an
   * error output; one that arrives later is reported here. {@link #settled} decides which.
   */
  private final class PendingAck implements Callback {
    private final AtomicBoolean settled = new AtomicBoolean();
    private final AtomicBoolean waiting = new AtomicBoolean(true);
    private final RecordFleakData event;
    private final int size;
    private final Map<String, String> metricTags;
    private final List<RecordFleakData> input;
    private volatile Exception rejection;

    PendingAck(
        RecordFleakData event,
        int size,
        Map<String, String> metricTags,
        List<RecordFleakData> input) {
      // Held until the ack only when a rejection will be reported
      this.event = input == null ? null : event;
      this.size = size;
      this.metricTags = metricTags;
      this.input = input;
    }

    @Override
    public void onCompletion(RecordMetadata metadata, Exception exception) {
      if (exception == null) {
        if (waiting.compareAndSet(true, false)) {
          stalledSends.acknowledged();
        }
        unsettledSends.decrementAndGet();
        asyncDeliveredCountCounter.increase(metricTags);
        asyncDeliveredSizeCounter.increase(size, metricTags);
        return;
      }
      endWait();
      rejection = exception;
      if (settled.compareAndSet(false, true)) {
        return;
      }
      log.error("Kafka broker did not acknowledge a record sent to topic {}", topic, exception);
      asyncErrorCounter.increase(metricTags);
      asyncErrorCounter.recordErrorSample(sendFailed(exception));
      holdCommitUnlessPermanent(exception);
      if (isPermanentRecordFailure(exception)) {
        if (input != null) {
          rejectedWrites.add(new RejectedWrite(input, event, sendFailed(exception)));
        }
        unsettledSends.decrementAndGet();
      }
    }

    /** A send that throws may or may not have called back. */
    void endWait() {
      if (waiting.compareAndSet(true, false)) {
        stalledSends.ended();
      }
    }

    Exception rejectionDuringSend() {
      return settled.compareAndSet(false, true) ? null : rejection;
    }
  }

  private record Inflight(RecordFleakData event, int size, Future<RecordMetadata> future) {}
}
