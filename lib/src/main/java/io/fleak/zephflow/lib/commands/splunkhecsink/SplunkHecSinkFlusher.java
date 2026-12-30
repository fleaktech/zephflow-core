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
package io.fleak.zephflow.lib.commands.splunkhecsink;

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.Lists;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.execution.EffectOutcome;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.FleakErrorText;
import io.fleak.zephflow.lib.commands.sink.AbstractBufferedFlusher;
import io.fleak.zephflow.lib.commands.sink.DestinationErrors;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.http.HttpTimeoutException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import okhttp3.Call;
import okhttp3.Callback;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okio.BufferedSink;
import org.apache.commons.lang3.tuple.Pair;

/**
 * Sends batches to a Splunk HTTP Event Collector. HEC answers 200 on receipt, before indexing, and
 * this sink does not poll indexer acknowledgment: a 200 counts as delivered, so store-and-forward
 * protects records only until HEC receives them. On a token with indexer acknowledgment, the
 * acknowledgments left on this sink's one request channel are never queried.
 */
@Slf4j
public class SplunkHecSinkFlusher extends AbstractBufferedFlusher<SplunkHecOutboundEvent> {

  private static final String REQUEST_FAILED = "Splunk HEC request failed";
  private static final int PAYLOAD_TOO_LARGE = 413;
  private static final HecDestinationFailureClassifier CLASSIFIER =
      new HecDestinationFailureClassifier();

  private final String hecUrl;
  private final String authHeader;
  private final OkHttpClient httpClient;
  private final int batchSize;
  private final long flushIntervalMs;
  // indexer acknowledgment tokens refuse requests without a channel
  private final String requestChannel = UUID.randomUUID().toString();

  public SplunkHecSinkFlusher(
      String hecUrl,
      String hecToken,
      OkHttpClient httpClient,
      int batchSize,
      long flushIntervalMs,
      DlqWriter dlqWriter,
      JobContext jobContext,
      String nodeId,
      FleakCounter sinkOutputCounter,
      FleakCounter outputSizeCounter,
      FleakCounter sinkErrorCounter) {
    super(dlqWriter, jobContext, nodeId, sinkOutputCounter, outputSizeCounter, sinkErrorCounter);
    this.hecUrl = hecUrl;
    this.authHeader = "Splunk " + hecToken;
    this.httpClient = httpClient;
    this.batchSize = batchSize;
    this.flushIntervalMs = flushIntervalMs;
  }

  @Override
  protected int getBatchSize() {
    return batchSize;
  }

  @Override
  protected long getFlushIntervalMs() {
    return flushIntervalMs;
  }

  @Override
  protected String getSchedulerThreadName() {
    return "splunk-hec-flusher-timer";
  }

  @Override
  protected void ensureCanWriteRecord(SplunkHecOutboundEvent record) {}

  @Override
  protected SimpleSinkCommand.FlushResult doFlushWithRecovery(
      List<Pair<RecordFleakData, SplunkHecOutboundEvent>> batch) {
    List<SimpleSinkCommand.FlushResult> results = new ArrayList<>();
    boolean storeRestToKeepOrder = false;
    for (List<Pair<RecordFleakData, SplunkHecOutboundEvent>> slice :
        Lists.partition(batch, batchSize)) {
      if (storeRestToKeepOrder) {
        results.add(storeBatch(slice, List.of()));
        continue;
      }
      try {
        results.add(sendWithRetry(slice));
      } catch (Exception e) {
        List<Pair<RecordFleakData, SplunkHecOutboundEvent>> failed = slice;
        Exception failure = e;
        if (e instanceof PartialDeliveryException partial) {
          results.add(partial.getDelivered());
          failed = partial.getRemaining();
          failure = partial.getFailure();
        }
        Optional<SimpleSinkCommand.FlushResult> stored = storeOnDestinationFailure(failed, failure);
        storeRestToKeepOrder = stored.isPresent();
        List<Pair<RecordFleakData, SplunkHecOutboundEvent>> lost = failed;
        Exception cause = failure;
        results.add(stored.orElseGet(() -> failedBatch(lost, cause)));
      }
    }
    return merge(results);
  }

  private static SimpleSinkCommand.FlushResult merge(List<SimpleSinkCommand.FlushResult> results) {
    int successCount = 0;
    long flushedDataSize = 0;
    List<ErrorOutput> errors = new ArrayList<>();
    for (SimpleSinkCommand.FlushResult result : results) {
      successCount += result.successCount();
      flushedDataSize += result.flushedDataSize();
      errors.addAll(result.errorOutputList());
    }
    return new SimpleSinkCommand.FlushResult(successCount, flushedDataSize, errors);
  }

  /**
   * Retries run per request inside {@link #doFlush}, so a resend never repeats delivered events.
   */
  @Override
  protected SimpleSinkCommand.FlushResult doFlushWithRetry(
      List<Pair<RecordFleakData, SplunkHecOutboundEvent>> slice) throws Exception {
    return doFlush(slice);
  }

  /**
   * Sends the slice, splitting what HEC refuses as a whole: a 413 request is halved until it fits
   * or one event is left, and a request refused at a numbered event keeps the events before it,
   * fails that event and resends the rest. A failure after some events were delivered is a {@link
   * PartialDeliveryException} naming the events not yet sent.
   */
  @Override
  protected SimpleSinkCommand.FlushResult doFlush(
      List<Pair<RecordFleakData, SplunkHecOutboundEvent>> slice) throws Exception {
    Delivery delivery = new Delivery();
    try {
      deliver(slice, delivery);
    } catch (Exception e) {
      List<Pair<RecordFleakData, SplunkHecOutboundEvent>> rest = delivery.unhandled(slice);
      boolean partial = delivery.handledCount() > 0;
      if (e instanceof InterruptedException && (boundedHooks != null || !partial)) {
        throw e;
      }
      if (boundedHooks != null
          && (e instanceof HecResponseException || partial || delivery.inFlight < slice.size())) {
        return delivery.boundedResult(
            slice.size(),
            rest,
            e,
            e instanceof HecResponseException ? e.getMessage() : describeFailure(e));
      }
      if (!partial) {
        throw e;
      }
      logRefusals(delivery, slice.size());
      throw new PartialDeliveryException(delivery.result(slice.size(), false), rest, e);
    }
    logRefusals(delivery, slice.size());
    return delivery.result(slice.size(), boundedHooks != null);
  }

  private void logRefusals(Delivery delivery, int sliceSize) {
    if (boundedHooks == null && !delivery.errors.isEmpty()) {
      log.error(
          "Splunk HEC refused {} of {} events; last: {}",
          delivery.errors.size(),
          sliceSize,
          delivery.errors.getLast().errorMessage());
    }
  }

  private void deliver(
      List<Pair<RecordFleakData, SplunkHecOutboundEvent>> events, Delivery delivery)
      throws Exception {
    List<Pair<RecordFleakData, SplunkHecOutboundEvent>> pending = events;
    while (!pending.isEmpty()) {
      HecResponseException refused;
      delivery.inFlight = pending.size();
      try {
        sendWithRetries(pending);
        delivery.deliver(pending);
        return;
      } catch (HecResponseException e) {
        refused = e;
      }
      delivery.lastStatus = refused.getStatus();
      if (refused.getStatus() == PAYLOAD_TOO_LARGE) {
        if (pending.size() == 1) {
          delivery.fail(pending, describeFailure(refused));
          return;
        }
        int half = pending.size() / 2;
        deliver(pending.subList(0, half), delivery);
        deliver(pending.subList(half, pending.size()), delivery);
        return;
      }
      boolean destinationFailure = CLASSIFIER.isDestinationFailure(refused);
      int at = refused.refusedEventIndex(pending.size());
      if (at < 0) {
        if (destinationFailure) {
          throw refused;
        }
        delivery.fail(pending, describeFailure(refused));
        return;
      }
      delivery.deliver(pending.subList(0, at));
      if (destinationFailure && storesFailuresOnDestinationFailure()) {
        // a refused configured index: store from that event on so the store keeps the order
        delivery.inFlight = pending.size() - at;
        throw refused;
      }
      if (!destinationFailure) {
        delivery.fail(pending.subList(at, at + 1), describeFailure(refused));
        pending = pending.subList(at + 1, pending.size());
        continue;
      }
      // a refused configured index refuses every later event without its own index too
      String reason = describeFailure(refused);
      List<Pair<RecordFleakData, SplunkHecOutboundEvent>> ownIndex = new ArrayList<>();
      for (Pair<RecordFleakData, SplunkHecOutboundEvent> event :
          pending.subList(at, pending.size())) {
        if (event != pending.get(at) && SplunkHecSinkMessageProcessor.setsIndex(event.getLeft())) {
          ownIndex.add(event);
        } else {
          delivery.fail(List.of(event), reason, true);
        }
      }
      pending = ownIndex;
    }
  }

  private void sendWithRetries(List<Pair<RecordFleakData, SplunkHecOutboundEvent>> events)
      throws Exception {
    for (int attempt = 1; ; attempt++) {
      if (Thread.currentThread().isInterrupted()) {
        throw new InterruptedException("Splunk HEC flush interrupted");
      }
      if (boundedHooks != null) {
        // a bounded write is sent once; its outcome is counted, not retried
        sendOnce(events);
        return;
      }
      try {
        sendOnce(events);
        return;
      } catch (HecResponseException e) {
        countFailedAttempt(e);
        if (!e.isRetryable() || !shouldRetry(attempt, e)) {
          throw e;
        }
        awaitRetry(attempt, e);
      } catch (IOException e) {
        countFailedAttempt(e);
        if (!shouldRetry(attempt, e)) {
          throw e;
        }
        awaitRetry(attempt, e);
      }
    }
  }

  private void sendOnce(List<Pair<RecordFleakData, SplunkHecOutboundEvent>> events)
      throws Exception {
    ByteArrayOutputStream buf = new ByteArrayOutputStream();
    for (Pair<RecordFleakData, SplunkHecOutboundEvent> event : events) {
      buf.write(event.getRight().preEncodedNdjsonLine());
    }
    Request request =
        new Request.Builder()
            .url(hecUrl)
            .header("Authorization", authHeader)
            .header("X-Splunk-Request-Channel", requestChannel)
            .post(new OneShotJsonBody(buf.toByteArray()))
            .build();

    HecReply reply = send(request);
    if (reply.status() == 200) {
      log.debug("Successfully sent {} events to Splunk HEC", events.size());
      return;
    }
    HecResponseException failure =
        HecResponseException.fromResponse(
            reply.status(), reply.body(), events.stream().map(Pair::getLeft).toList());
    if (boundedHooks == null && !failure.isRetryable()) {
      if (CLASSIFIER.isDestinationFailure(failure)) {
        log.error("Splunk HEC returned status {}: {}", reply.status(), reply.body());
      } else {
        log.debug("Splunk HEC refused events with status {}: {}", reply.status(), reply.body());
      }
    }
    throw failure;
  }

  /** What one slice's requests delivered and failed, in slice order. */
  private static final class Delivery {
    private final Set<Pair<RecordFleakData, SplunkHecOutboundEvent>> handled =
        Collections.newSetFromMap(new IdentityHashMap<>());
    private int delivered;
    private long bytes;
    private int lastStatus;
    // events of the request being sent when a failure ends the slice
    private int inFlight;
    private final List<ErrorOutput> errors = new ArrayList<>();

    int handledCount() {
      return handled.size();
    }

    List<Pair<RecordFleakData, SplunkHecOutboundEvent>> unhandled(
        List<Pair<RecordFleakData, SplunkHecOutboundEvent>> slice) {
      return slice.stream().filter(event -> !handled.contains(event)).toList();
    }

    void deliver(List<Pair<RecordFleakData, SplunkHecOutboundEvent>> events) {
      handled.addAll(events);
      delivered += events.size();
      for (Pair<RecordFleakData, SplunkHecOutboundEvent> event : events) {
        bytes += event.getRight().preEncodedNdjsonLine().length;
      }
    }

    void fail(List<Pair<RecordFleakData, SplunkHecOutboundEvent>> events, String reason) {
      fail(events, reason, false);
    }

    void fail(
        List<Pair<RecordFleakData, SplunkHecOutboundEvent>> events,
        String reason,
        boolean destinationFailure) {
      handled.addAll(events);
      events.forEach(
          event -> errors.add(new ErrorOutput(event.getLeft(), reason, destinationFailure)));
    }

    SimpleSinkCommand.FlushResult result(int attempted, boolean bounded) {
      if (!bounded || errors.isEmpty()) {
        return new SimpleSinkCommand.FlushResult(delivered, bytes, List.copyOf(errors));
      }
      return new SimpleSinkCommand.FlushResult(
          delivered,
          bytes,
          List.copyOf(errors),
          EffectOutcome.counted(
              attempted, delivered, errors.size(), 0, 0, "hec_http_" + lastStatus));
    }

    SimpleSinkCommand.FlushResult boundedResult(
        int attempted,
        List<Pair<RecordFleakData, SplunkHecOutboundEvent>> rest,
        Exception failure,
        String reason) {
      int status = failure instanceof HecResponseException refused ? refused.getStatus() : 0;
      boolean rejected = status >= 400 && status < 500 && status != 408;
      int sent = Math.min(inFlight, rest.size());
      int notAttempted = rest.size() - sent;
      int rejectedBefore = errors.size();
      fail(rest, reason);
      return new SimpleSinkCommand.FlushResult(
          delivered,
          bytes,
          List.copyOf(errors),
          EffectOutcome.counted(
              attempted - notAttempted,
              delivered,
              rejectedBefore + (rejected ? sent : 0),
              rejected ? 0 : sent,
              notAttempted,
              status == 0 ? "hec_connection" : "hec_http_" + status));
    }
  }

  /** Some events of a slice were delivered before {@code failure}; the rest were not sent. */
  @Getter
  static final class PartialDeliveryException extends Exception {
    private final SimpleSinkCommand.FlushResult delivered;
    private final List<Pair<RecordFleakData, SplunkHecOutboundEvent>> remaining;
    private final Exception failure;

    PartialDeliveryException(
        SimpleSinkCommand.FlushResult delivered,
        List<Pair<RecordFleakData, SplunkHecOutboundEvent>> remaining,
        Exception failure) {
      super(failure.getMessage(), failure);
      this.delivered = delivered;
      this.remaining = remaining;
      this.failure = failure;
    }
  }

  private record HecReply(int status, String body) {}

  /**
   * Sends and reads the whole reply on the client's dispatcher, so that an interrupt of the calling
   * thread cancels the call at any point. A timeout is reported as an {@link HttpTimeoutException}:
   * OkHttp's {@link InterruptedIOException} would otherwise read as an interrupt and stop the
   * retries.
   */
  private HecReply send(Request request) throws IOException, InterruptedException {
    Call call = httpClient.newCall(request);
    CompletableFuture<HecReply> reply = new CompletableFuture<>();
    call.enqueue(
        new Callback() {
          @Override
          public void onFailure(Call failedCall, IOException failure) {
            reply.completeExceptionally(failure);
          }

          @Override
          public void onResponse(Call answeredCall, Response response) {
            try (response) {
              reply.complete(new HecReply(response.code(), response.body().string()));
            } catch (IOException failure) {
              reply.completeExceptionally(failure);
            }
          }
        });
    try {
      return reply.get();
    } catch (InterruptedException interrupted) {
      call.cancel();
      throw interrupted;
    } catch (ExecutionException failed) {
      if (failed.getCause() instanceof InterruptedIOException timeout) {
        HttpTimeoutException translated = new HttpTimeoutException("Splunk HEC request timed out");
        translated.addSuppressed(timeout);
        throw translated;
      }
      throw (IOException) failed.getCause();
    }
  }

  /** Fleak's own sentence for the failure; OkHttp's text names the HEC URL. */
  @Override
  public String describeFailure(Throwable failure) {
    if (failure instanceof PartialDeliveryException partial) {
      failure = partial.getFailure();
    }
    return FleakErrorText.of(failure).orElse(REQUEST_FAILED);
  }

  @Override
  public void close() {
    stopFlushTimer();
    if (dlqWriter != null) {
      try {
        dlqWriter.close();
      } catch (Exception e) {
        log.warn("Failed to close DLQ writer", e);
      }
    }
  }

  /**
   * One-shot, so OkHttp never resends a request the server may have received, on the same address
   * or the host's next one. A connection that fails before the request is sent still moves on to
   * the next address.
   */
  private static final class OneShotJsonBody extends RequestBody {
    private static final MediaType JSON = MediaType.get("application/json");

    private final byte[] bytes;

    private OneShotJsonBody(byte[] bytes) {
      this.bytes = bytes;
    }

    @Override
    public MediaType contentType() {
      return JSON;
    }

    @Override
    public long contentLength() {
      return bytes.length;
    }

    @Override
    public void writeTo(BufferedSink sink) throws IOException {
      sink.write(bytes);
    }

    @Override
    public boolean isOneShot() {
      return true;
    }
  }

  /**
   * A non-200 HEC response, keeping the HTTP status and the HEC {@code code} of its body. The
   * message names only those two, never the body's text. {@code recordIndexRefused} is set when HEC
   * refused an index that the refused record set itself.
   */
  @Getter
  static final class HecResponseException extends Exception {
    private static final int INCORRECT_INDEX = 7;

    private static final Set<Integer> NUMBERED_FROM_ZERO = Set.of(6, 12, 13, 15);

    private final int status;
    private final Integer hecCode;
    private final boolean recordIndexRefused;
    private final Integer invalidEventNumber;

    private HecResponseException(
        int status,
        Integer hecCode,
        boolean recordIndexRefused,
        Integer invalidEventNumber,
        String message) {
      super(message);
      this.status = status;
      this.hecCode = hecCode;
      this.recordIndexRefused = recordIndexRefused;
      this.invalidEventNumber = invalidEventNumber;
    }

    static HecResponseException fromResponse(int status, String body) {
      return fromResponse(status, body, List.of());
    }

    static HecResponseException fromResponse(
        int status, String body, List<RecordFleakData> events) {
      String text = body == null ? "" : body;
      Integer hecCode = null;
      Integer invalidEvent = null;
      try {
        JsonNode node = OBJECT_MAPPER.readTree(text);
        JsonNode codeNode = node.path("code");
        if (codeNode.isInt()) {
          hecCode = codeNode.asInt();
        }
        JsonNode eventNode = node.path("invalid-event-number");
        if (eventNode.isInt()) {
          invalidEvent = eventNode.asInt();
        }
      } catch (Exception ignore) {
      }
      boolean recordIndexRefused =
          status == 400
              && Integer.valueOf(INCORRECT_INDEX).equals(hecCode)
              && refusedEventSetsIndex(events, invalidEvent);
      return new HecResponseException(
          status,
          hecCode,
          recordIndexRefused,
          invalidEvent,
          DestinationErrors.describe(REQUEST_FAILED, codeDetail(hecCode), status));
    }

    private static String codeDetail(Integer hecCode) {
      if (hecCode == null) {
        return null;
      }
      return switch (hecCode) {
        case 10 -> "HEC code 10, data channel missing; check the token's indexer acknowledgment";
        case 11 -> "HEC code 11, invalid data channel; check the token's indexer acknowledgment";
        default -> "HEC code " + hecCode;
      };
    }

    /**
     * For code 7, HEC (checked on Splunk 10.4.4) reports {@code invalid-event-number} counting from
     * 1, while other codes count from 0. Without a usable number, any record that sets its own
     * index is taken as the cause.
     */
    private static boolean refusedEventSetsIndex(
        List<RecordFleakData> events, Integer invalidEventNumber) {
      if (invalidEventNumber != null
          && invalidEventNumber >= 1
          && invalidEventNumber <= events.size()) {
        return SplunkHecSinkMessageProcessor.setsIndex(events.get(invalidEventNumber - 1));
      }
      return events.stream().anyMatch(SplunkHecSinkMessageProcessor::setsIndex);
    }

    boolean isRetryable() {
      return status == 429 || status >= 500;
    }

    /**
     * The position of the refused event in a request of {@code size} events, or -1. HEC counts from
     * 1 for code 7 and from 0 for codes 6, 12, 13 and 15 (checked on Splunk 10.4.4).
     */
    int refusedEventIndex(int size) {
      if (status != 400 || hecCode == null || invalidEventNumber == null) {
        return -1;
      }
      int index;
      if (hecCode == INCORRECT_INDEX) {
        index = invalidEventNumber - 1;
      } else if (NUMBERED_FROM_ZERO.contains(hecCode)) {
        index = invalidEventNumber;
      } else {
        return -1;
      }
      return index >= 0 && index < size ? index : -1;
    }
  }
}
