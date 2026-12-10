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
import java.util.List;
import java.util.Optional;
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

@Slf4j
public class SplunkHecSinkFlusher extends AbstractBufferedFlusher<SplunkHecOutboundEvent> {

  private static final String REQUEST_FAILED = "Splunk HEC request failed";

  private final String hecUrl;
  private final String authHeader;
  private final OkHttpClient httpClient;
  private final int batchSize;
  private final long flushIntervalMs;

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
        Optional<SimpleSinkCommand.FlushResult> stored = storeOnDestinationFailure(slice, e);
        storeRestToKeepOrder = stored.isPresent();
        results.add(stored.orElseGet(() -> createCompleteFailureResult(slice, describeFailure(e))));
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

  @Override
  protected SimpleSinkCommand.FlushResult doFlushWithRetry(
      List<Pair<RecordFleakData, SplunkHecOutboundEvent>> slice) throws Exception {
    for (int attempt = 1; ; attempt++) {
      if (Thread.currentThread().isInterrupted()) {
        throw new InterruptedException("Splunk HEC flush interrupted");
      }
      try {
        return doFlush(slice);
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

  @Override
  protected SimpleSinkCommand.FlushResult doFlush(
      List<Pair<RecordFleakData, SplunkHecOutboundEvent>> slice) throws Exception {
    ByteArrayOutputStream buf = new ByteArrayOutputStream();
    for (Pair<RecordFleakData, SplunkHecOutboundEvent> event : slice) {
      buf.write(event.getRight().preEncodedNdjsonLine());
    }
    byte[] bodyBytes = buf.toByteArray();

    Request request =
        new Request.Builder()
            .url(hecUrl)
            .header("Authorization", authHeader)
            .post(new OneShotJsonBody(bodyBytes))
            .build();

    HecReply reply = send(request);
    int status = reply.status();
    String responseBody = reply.body();

    if (status == 200) {
      log.debug("Successfully sent {} events to Splunk HEC", slice.size());
      return new SimpleSinkCommand.FlushResult(slice.size(), bodyBytes.length, List.of());
    }

    HecResponseException failure =
        HecResponseException.fromResponse(
            status, responseBody, slice.stream().map(Pair::getLeft).toList());
    String reason = failure.getMessage();
    if (boundedHooks != null) {
      boolean rejected = status >= 400 && status < 500 && status != 408;
      return new SimpleSinkCommand.FlushResult(
          0,
          0,
          slice.stream().map(event -> new ErrorOutput(event.getLeft(), reason)).toList(),
          EffectOutcome.counted(
              slice.size(),
              0,
              rejected ? slice.size() : 0,
              rejected ? 0 : slice.size(),
              0,
              "hec_http_" + status));
    }
    if (!failure.isRetryable()) {
      log.error("Splunk HEC returned status {}: {}", status, responseBody);
    }
    throw failure;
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

    private final int status;
    private final Integer hecCode;
    private final boolean recordIndexRefused;

    private HecResponseException(
        int status, Integer hecCode, boolean recordIndexRefused, String message) {
      super(message);
      this.status = status;
      this.hecCode = hecCode;
      this.recordIndexRefused = recordIndexRefused;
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
          DestinationErrors.describe(
              REQUEST_FAILED, hecCode == null ? null : "HEC code " + hecCode, status));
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
  }
}
