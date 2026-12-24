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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.api.metric.MetricClientProvider.NoopMetricClientProvider.NoopFleakCounter;
import io.fleak.zephflow.lib.commands.source.BatchCommitStrategy;
import io.fleak.zephflow.lib.commands.source.Fetcher;
import io.fleak.zephflow.lib.commands.source.SourceLoopHarness;
import io.fleak.zephflow.lib.deadletter.DeadLetter;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.S3Client;

class SourceCommitAfterDeadLetterUploadTest {

  private static final SerializedEvent EVENT = new SerializedEvent(null, "v".getBytes(), null);

  private final S3Client s3Client = mock(S3Client.class);
  private final List<Long> uploadsSeenAtCommit = new ArrayList<>();
  private S3DlqWriter dlqWriter;

  @BeforeEach
  void setUp() {
    dlqWriter =
        new S3DlqWriter(
            s3Client,
            "bucket",
            100,
            600_000,
            null,
            "dead-letters",
            "deadletter",
            new NoopFleakCounter(),
            new NoopFleakCounter(),
            S3DlqWriter.AWS_UPLOADS);
    dlqWriter.open();
  }

  @AfterEach
  void tearDown() {
    dlqWriter.bufferedWriter.abort();
  }

  @Test
  void acknowledgingSourceCommitsAfterTheDeadLetterIsUploaded() {
    runFetchWithFirstRecordFailing(this::recordUploads);

    assertEquals(List.of(1L), uploadsSeenAtCommit);
    assertEquals(0, dlqWriter.bufferedWriter.getBufferSize());
  }

  @Test
  void positionSourceCommitsAfterTheDeadLetterIsUploaded() {
    Fetcher.PositionCommitter committer =
        new Fetcher.PositionCommitter() {
          @Override
          public Fetcher.Position positionThrough(int handledRecords) {
            return SourceCommitAfterDeadLetterUploadTest.this::recordUploads;
          }

          @Override
          public void commit() {
            throw new AssertionError("positions are committed through positionThrough");
          }
        };

    runFetchWithFirstRecordFailing(committer);

    assertEquals(List.of(1L), uploadsSeenAtCommit);
  }

  private void recordUploads() {
    uploadsSeenAtCommit.add(
        mockingDetails(s3Client).getInvocations().stream()
            .filter(invocation -> invocation.getMethod().getName().equals("putObject"))
            .count());
  }

  private void runFetchWithFirstRecordFailing(Fetcher.Committer committer) {
    @SuppressWarnings("unchecked")
    Fetcher<SerializedEvent> fetcher = mock(Fetcher.class);
    when(fetcher.fetch()).thenReturn(List.of(EVENT, EVENT));
    when(fetcher.committer()).thenReturn(committer);
    when(fetcher.commitStrategy()).thenReturn(BatchCommitStrategy.ofBatchSize(100));

    SourceLoopHarness.run(
        fetcher,
        SourceLoopHarness.oneEventPerRecord(),
        SourceLoopHarness.failing(record -> record == 1),
        new ForwardingDlqWriter());
  }

  /** The harness's encoder is a mock that serializes to null, so the event is put back here. */
  private final class ForwardingDlqWriter extends DlqWriter {
    @Override
    public void writeToDlq(
        long processingTs, SerializedEvent serializedEvent, String errorMsg, String nodeId) {
      dlqWriter.writeToDlq(processingTs, EVENT, errorMsg, nodeId);
    }

    @Override
    protected void doWrite(DeadLetter deadLetter) {}

    @Override
    public void flush() {
      dlqWriter.flush();
    }

    @Override
    public void open() {}

    @Override
    public void close() {}
  }
}
