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

import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_NAME_DLQ_RECORDS_NOT_WRITTEN;
import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_NAME_SINK_WRITE_FAILURE_COUNT;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

class S3DlqWriterHungStoreTest {

  private final FleakCounter unwrittenDeadLetterCounter = mock(FleakCounter.class);
  private final FleakCounter failedWriteCounter = mock(FleakCounter.class);

  @Test
  void uploadSetsAnAttemptDeadlineBasedOnSerializedBytes() {
    S3Client client = mock();
    try (S3DlqWriter writer = storageWriter(client, 1)) {
      writer.writeToDlq(1L, event(new byte[12_345]), "error", "node-1");
      var request = ArgumentCaptor.forClass(PutObjectRequest.class);
      var body = ArgumentCaptor.forClass(RequestBody.class);
      verify(client).putObject(request.capture(), body.capture());
      long bytes = body.getValue().optionalContentLength().orElseThrow();
      var limits = request.getValue().overrideConfiguration().orElseThrow();
      assertEquals(
          Duration.ofSeconds(15).plusMillis(bytes / 1000),
          limits.apiCallAttemptTimeout().orElseThrow());
      assertTrue(limits.apiCallTimeout().isEmpty());
    }
  }

  @Test
  void closeSharesItsDeadlineAcrossThreeAttemptsAndCountsTheBatchOnce() {
    S3Client client = mock();
    when(client.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
        .thenThrow(new IllegalStateException("store unavailable"));
    try (S3DlqWriter writer = storageWriter(client, 100)) {
      writer.writeToDlq(1L, event("a".getBytes()), "error", "node-1");
      writer.writeToDlq(2L, event("b".getBytes()), "error", "node-1");
    }

    var request = ArgumentCaptor.forClass(PutObjectRequest.class);
    verify(client, times(3)).putObject(request.capture(), any(RequestBody.class));
    var previous = Duration.ofSeconds(30);
    for (var put : request.getAllValues()) {
      var remaining = put.overrideConfiguration().orElseThrow().apiCallTimeout().orElseThrow();
      assertTrue(remaining.isPositive() && remaining.compareTo(previous) < 0);
      previous = remaining;
    }
    verify(unwrittenDeadLetterCounter).increase(2, Map.of());
  }

  private S3DlqWriter storageWriter(S3Client client, int batchSize) {
    return new S3DlqWriter(
        client,
        "dlq",
        batchSize,
        600_000,
        "prefix",
        "dead-letters",
        "deadletter",
        unwrittenDeadLetterCounter,
        failedWriteCounter,
        S3DlqWriter.STORAGE_UPLOADS);
  }

  @Test
  void interruptStopsRetryingKeepsTheFlagAndCountsTheBatch() throws Exception {
    DlqWriter writer = writer(HungS3Server.refusingEndpoint(), 1, unwrittenDeadLetterCounter);
    writer.open();
    AtomicBoolean interruptedAfterWrite = new AtomicBoolean();
    Thread pipeline =
        new Thread(
            () -> {
              assertThrows(
                  DeadLetterNotStoredException.class,
                  () -> writer.writeToDlq(1L, event("a".getBytes()), "error", "node-1"));
              interruptedAfterWrite.set(Thread.currentThread().isInterrupted());
            });
    pipeline.start();
    Thread.sleep(300);

    pipeline.interrupt();
    pipeline.join(2_000);

    assertFalse(pipeline.isAlive(), "kept retrying after the interrupt");
    assertTrue(interruptedAfterWrite.get());
    verify(unwrittenDeadLetterCounter).increase(1, Map.of());
    writer.close();
  }

  static DlqWriter writer(String endpoint, int batchSize, FleakCounter unwrittenDeadLetterCounter) {
    MetricClientProvider metricClientProvider = mock(MetricClientProvider.class);
    when(metricClientProvider.counter(METRIC_NAME_DLQ_RECORDS_NOT_WRITTEN, Map.of()))
        .thenReturn(unwrittenDeadLetterCounter);
    when(metricClientProvider.counter(METRIC_NAME_SINK_WRITE_FAILURE_COUNT, Map.of()))
        .thenReturn(mock(FleakCounter.class));
    JobContext.S3DlqConfig config =
        JobContext.S3DlqConfig.builder()
            .region("us-east-1")
            .bucket("dlq")
            .batchSize(batchSize)
            .flushIntervalMillis(600_000)
            .accessKeyId("access-" + UUID.randomUUID())
            .secretAccessKey("x-" + UUID.randomUUID())
            .s3EndpointOverride(endpoint)
            .build();
    return DlqWriterFactory.createDlqWriter(config, "prefix", metricClientProvider, Map.of());
  }

  static SerializedEvent event(byte[] value) {
    return new SerializedEvent(null, value, Map.of());
  }
}
