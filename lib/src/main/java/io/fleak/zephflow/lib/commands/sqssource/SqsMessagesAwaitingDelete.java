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

import com.google.common.collect.Lists;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchRequest;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchRequestEntry;

/**
 * The received messages whose delete waits for the sinks, by receipt handle, with when each turns
 * visible again. Used on the fetching thread only.
 */
@Slf4j
public final class SqsMessagesAwaitingDelete {

  private static final int VISIBILITY_EXTENSION_MARGIN_SECONDS = 5;
  private static final int MAX_BATCH_ENTRIES = 10;

  private final SqsClient sqsClient;
  private final String queueUrl;
  private final int waitTimeSeconds;
  private final int visibilityTimeoutSeconds;
  private final LongSupplier nanoClock;
  private final Map<String, Long> visibleAgainNanosByReceiptHandle = new LinkedHashMap<>();

  public SqsMessagesAwaitingDelete(
      SqsClient sqsClient,
      String queueUrl,
      int waitTimeSeconds,
      int visibilityTimeoutSeconds,
      LongSupplier nanoClock) {
    this.sqsClient = sqsClient;
    this.queueUrl = queueUrl;
    this.waitTimeSeconds = waitTimeSeconds;
    this.visibilityTimeoutSeconds = visibilityTimeoutSeconds;
    this.nanoClock = nanoClock;
  }

  /** When a message received now turns visible again. */
  public long visibleAgainNanosOfReceiveNow() {
    return nanoClock.getAsLong() + Duration.ofSeconds(visibilityTimeoutSeconds).toNanos();
  }

  public void add(String receiptHandle, long visibleAgainNanos) {
    visibleAgainNanosByReceiptHandle.put(receiptHandle, visibleAgainNanos);
  }

  public void remove(String receiptHandle) {
    visibleAgainNanosByReceiptHandle.remove(receiptHandle);
  }

  /**
   * Keeps the messages whose delete waits for the sinks invisible through the coming receive, so
   * SQS does not hand them out again with a new receipt handle that the delete would not match.
   */
  public void extendVisibilityThroughReceive() {
    if (visibilityTimeoutSeconds <= 0 || visibleAgainNanosByReceiptHandle.isEmpty()) {
      return;
    }
    int receiveSeconds = waitTimeSeconds + VISIBILITY_EXTENSION_MARGIN_SECONDS;
    int extensionSeconds = Math.max(visibilityTimeoutSeconds, receiveSeconds);
    long now = nanoClock.getAsLong();
    long receiveEndsNanos = now + Duration.ofSeconds(receiveSeconds).toNanos();
    List<String> lapsing =
        visibleAgainNanosByReceiptHandle.entrySet().stream()
            .filter(entry -> entry.getValue() <= receiveEndsNanos)
            .map(Map.Entry::getKey)
            .toList();
    long visibleAgainNanos = now + Duration.ofSeconds(extensionSeconds).toNanos();
    for (List<String> batch : Lists.partition(lapsing, MAX_BATCH_ENTRIES)) {
      extendVisibility(batch, extensionSeconds, visibleAgainNanos);
    }
  }

  private void extendVisibility(
      List<String> receiptHandles, int extensionSeconds, long visibleAgainNanos) {
    List<ChangeMessageVisibilityBatchRequestEntry> entries = new ArrayList<>();
    for (int index = 0; index < receiptHandles.size(); index++) {
      entries.add(
          ChangeMessageVisibilityBatchRequestEntry.builder()
              .id(String.valueOf(index))
              .receiptHandle(receiptHandles.get(index))
              .visibilityTimeout(extensionSeconds)
              .build());
    }
    List<BatchResultErrorEntry> failed;
    try {
      failed =
          sqsClient
              .changeMessageVisibilityBatch(
                  ChangeMessageVisibilityBatchRequest.builder()
                      .queueUrl(queueUrl)
                      .entries(entries)
                      .build())
              .failed();
    } catch (Exception e) {
      log.warn("Failed to extend the visibility of SQS messages awaiting delete", e);
      return;
    }
    Map<String, BatchResultErrorEntry> failureById = new HashMap<>();
    failed.forEach(failure -> failureById.put(failure.id(), failure));
    for (int index = 0; index < receiptHandles.size(); index++) {
      String receiptHandle = receiptHandles.get(index);
      BatchResultErrorEntry failure = failureById.get(String.valueOf(index));
      if (failure == null) {
        visibleAgainNanosByReceiptHandle.put(receiptHandle, visibleAgainNanos);
        continue;
      }
      log.warn(
          "Failed to extend the visibility of SQS message with receiptHandle {}: {} {}",
          receiptHandle,
          failure.code(),
          failure.message());
      // A rejected handle (expired, or the message is visible again) cannot be extended any more
      if (Boolean.TRUE.equals(failure.senderFault())) {
        visibleAgainNanosByReceiptHandle.remove(receiptHandle);
      }
    }
  }
}
