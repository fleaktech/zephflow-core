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
package io.fleak.zephflow.lib.dlq;

import static io.fleak.zephflow.lib.utils.MiscUtils.threadSleep;

import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider.NoopMetricClientProvider.NoopFleakCounter;
import io.fleak.zephflow.lib.deadletter.DeadLetter;
import io.fleak.zephflow.lib.gcp.GcsClientFactory;
import io.fleak.zephflow.lib.utils.BufferedWriter;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class GcsDlqWriter extends DlqWriter {
  private static final int MAX_RETRIES = 3;
  private static final Duration CLOSE_DEADLINE = Duration.ofSeconds(30);
  private static final String DEFAULT_PATH_SEGMENT = "dead-letters";
  private static final String DEFAULT_FILE_PREFIX = "deadletter";

  @VisibleForTesting final BufferedWriter<DeadLetter> bufferedWriter;
  @VisibleForTesting final Storage storage;
  private final String bucketName;
  private final String keyPrefix;
  private final String pathSegment;
  private final String filePrefix;
  private final DeadLetterCommiterSerializer serializer;
  private final FleakCounter unwrittenDeadLetterCounter;
  // Null for samples, which may be dropped
  private final DeadLetterRetry retry;

  public static GcsDlqWriter createGcsDlqWriter(
      JobContext.GcsDlqConfig gcsDlqConfig,
      String keyPrefix,
      FleakCounter unwrittenDeadLetterCounter,
      FleakCounter failedWriteCounter) {
    return createWriter(
        gcsDlqConfig.getServiceAccountJson(),
        gcsDlqConfig.getBucket(),
        gcsDlqConfig.getBatchSize(),
        gcsDlqConfig.getFlushIntervalMillis(),
        keyPrefix,
        DEFAULT_PATH_SEGMENT,
        DEFAULT_FILE_PREFIX,
        unwrittenDeadLetterCounter,
        Objects.requireNonNull(failedWriteCounter));
  }

  public static GcsDlqWriter createGcsSampleWriter(
      JobContext.GcsDlqConfig gcsDlqConfig, String keyPrefix) {
    return createWriter(
        gcsDlqConfig.getServiceAccountJson(),
        gcsDlqConfig.getBucket(),
        gcsDlqConfig.getBatchSize(),
        gcsDlqConfig.getFlushIntervalMillis(),
        keyPrefix,
        "raw-data-samples",
        "sample",
        new NoopFleakCounter(),
        null);
  }

  private static GcsDlqWriter createWriter(
      String serviceAccountJson,
      String bucketName,
      int batchSize,
      long flushIntervalMillis,
      String keyPrefix,
      String pathSegment,
      String filePrefix,
      FleakCounter unwrittenDeadLetterCounter,
      FleakCounter failedWriteCounter) {
    Preconditions.checkArgument(
        batchSize > 0, "batchSize must be positive but provided %d", batchSize);
    Preconditions.checkArgument(
        flushIntervalMillis > 0,
        "flushIntervalMillis must be positive but provided %d",
        flushIntervalMillis);
    Storage storage = new GcsClientFactory().createStorageClient(serviceAccountJson);
    return new GcsDlqWriter(
        storage,
        bucketName,
        batchSize,
        flushIntervalMillis,
        keyPrefix,
        pathSegment,
        filePrefix,
        unwrittenDeadLetterCounter,
        failedWriteCounter);
  }

  /** Without a {@code failedWriteCounter} the writer is for samples, which may be dropped. */
  @VisibleForTesting
  GcsDlqWriter(
      Storage storage,
      String bucketName,
      int batchSize,
      long flushIntervalMillis,
      String keyPrefix,
      String pathSegment,
      String filePrefix,
      FleakCounter unwrittenDeadLetterCounter,
      FleakCounter failedWriteCounter) {
    this.storage = storage;
    this.bucketName = bucketName;
    this.keyPrefix = sanitizeKeyPrefix(keyPrefix);
    this.pathSegment = pathSegment;
    this.filePrefix = filePrefix;
    this.serializer = new DeadLetterCommiterSerializer();
    this.unwrittenDeadLetterCounter = unwrittenDeadLetterCounter;
    this.retry =
        failedWriteCounter == null
            ? null
            : new DeadLetterRetry("gs://" + bucketName, MAX_RETRIES + 1, failedWriteCounter);
    this.bufferedWriter =
        new BufferedWriter<>(
            batchSize,
            flushIntervalMillis,
            retry == null ? this::uploadToGcs : retry.guard(this::uploadToGcs),
            "gcs-" + pathSegment + "-flusher");
  }

  @Override
  public void open() {
    bufferedWriter.start();
  }

  @Override
  protected void doWrite(DeadLetter deadLetter) {
    bufferedWriter.write(deadLetter);
    throwIfGivenUp();
  }

  @Override
  public void flush() {
    bufferedWriter.flush();
    throwIfGivenUp();
  }

  /** The buffer logs what its flush handler throws, so a failed upload is reported here. */
  private void throwIfGivenUp() {
    if (retry != null) {
      retry.throwIfGivenUp();
    }
  }

  @Override
  public void limitRetries(Duration limit) {
    if (retry != null) {
      retry.limitTo(limit);
    }
  }

  @Override
  public void allowDropping() {
    if (retry != null) {
      retry.allowDropping();
    }
  }

  @Override
  public void stopRetrying() {
    if (retry != null) {
      retry.stop();
    }
  }

  @Override
  public void close() {
    if (retry != null) {
      retry.close(CLOSE_DEADLINE);
    }
    bufferedWriter.close();
    try {
      storage.close();
    } catch (Exception e) {
      log.warn("Failed to close GCS storage client", e);
    }
  }

  private static String sanitizeKeyPrefix(String prefix) {
    if (prefix == null) return null;
    String sanitized = prefix.strip();
    while (sanitized.startsWith("/")) sanitized = sanitized.substring(1);
    while (sanitized.endsWith("/")) sanitized = sanitized.substring(0, sanitized.length() - 1);
    return sanitized.isEmpty() ? null : sanitized;
  }

  @Override
  public void writeNow(List<DeadLetter> deadLetters) throws IOException {
    byte[] data = serializer.serialize(deadLetters);
    String objectName = generateObjectKey(System.currentTimeMillis(), deadLetters.size());
    if (retry != null && retry.isLimited()) {
      retry.untilStored(objectName, timeLeft -> upload(data, objectName));
    } else {
      uploadToGcsWithRetry(data, objectName);
    }
    log.info("Uploaded {} records to gs://{}/{}", deadLetters.size(), bucketName, objectName);
  }

  private void uploadToGcs(List<DeadLetter> batch) {
    long timestamp = System.currentTimeMillis();

    byte[] data;
    try {
      data = serializer.serialize(batch);
    } catch (Exception e) {
      unwrittenDeadLetterCounter.increase(batch.size(), Map.of());
      log.error(
          "Dropped {} {} records, serialization failed: {}",
          batch.size(),
          pathSegment,
          describeFailure(e));
      return;
    }

    String objectName = generateObjectKey(timestamp, batch.size());
    try {
      if (retry == null) {
        uploadToGcsWithRetry(data, objectName);
      } else {
        retry.untilStored(objectName, timeLeft -> upload(data, objectName));
      }
      log.info("Uploaded {} records to gs://{}/{}", batch.size(), bucketName, objectName);
    } catch (Exception e) {
      unwrittenDeadLetterCounter.increase(batch.size(), Map.of());
      log.error(
          "{} {} records not written, object {}: {}",
          batch.size(),
          pathSegment,
          objectName,
          e instanceof DeadLetterNotStoredException ? e.getMessage() : describeFailure(e));
    }
  }

  @VisibleForTesting
  String generateObjectKey(long timestamp, int recordCount) {
    Instant instant = Instant.ofEpochMilli(timestamp);
    ZonedDateTime utcDateTime = instant.atZone(ZoneOffset.UTC);

    String date =
        String.format(
            "%04d-%02d-%02d",
            utcDateTime.getYear(), utcDateTime.getMonthValue(), utcDateTime.getDayOfMonth());
    String hour = String.format("%02d", utcDateTime.getHour());
    String uuid = UUID.randomUUID().toString();

    String timePath =
        String.format(
            "%s/dt=%s/hr=%s/%s-%d_%s_n%d.avro",
            pathSegment, date, hour, filePrefix, timestamp, uuid, recordCount);
    if (keyPrefix != null && !keyPrefix.isEmpty()) {
      return keyPrefix + "/" + timePath;
    }
    return timePath;
  }

  private void upload(byte[] data, String objectName) {
    storage.create(BlobInfo.newBuilder(bucketName, objectName).build(), data);
  }

  private void uploadToGcsWithRetry(byte[] data, String objectName) {
    int attempt = 0;
    while (true) {
      try {
        upload(data, objectName);
        return;
      } catch (Exception e) {
        if (attempt >= MAX_RETRIES) {
          throw e;
        }
        log.warn(
            "Upload of {} failed (attempt {}/{}), retrying: {}",
            objectName,
            attempt + 1,
            MAX_RETRIES,
            describeFailure(e));
        threadSleep(1000L * (attempt + 1));
      }
      attempt++;
    }
  }
}
