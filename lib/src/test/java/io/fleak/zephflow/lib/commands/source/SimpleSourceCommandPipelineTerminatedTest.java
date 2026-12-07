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
package io.fleak.zephflow.lib.commands.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import io.fleak.zephflow.api.PipelineTerminatedException;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class SimpleSourceCommandPipelineTerminatedTest {

  record Outcome(int accepted, int commits, int deadLetters) {}

  private final AtomicInteger accepted = new AtomicInteger();
  private final AtomicInteger commits = new AtomicInteger();
  private final AtomicInteger deadLetters = new AtomicInteger();

  @Test
  void aTerminatedPipelineStopsTheSourceWithoutDeadLetteringOrCommittingTheRecords() {
    Fetcher<String> fetcher =
        new Fetcher<>() {
          @Override
          public List<String> fetch() {
            return List.of("a", "b", "c");
          }

          @Override
          public Committer committer() {
            return commits::incrementAndGet;
          }

          @Override
          public void close() {}
        };
    DlqWriter dlqWriter = mock(DlqWriter.class);
    doAnswer(invocation -> deadLetters.incrementAndGet())
        .when(dlqWriter)
        .writeToDlq(anyLong(), any(), anyString(), anyString());

    SourceLoopHarness.run(
        fetcher, SourceLoopHarness.oneEventPerRecord(), terminatedAtSecondRecord(), dlqWriter);

    assertEquals(
        new Outcome(2, 1, 0), new Outcome(accepted.get(), commits.get(), deadLetters.get()));
  }

  private SourceEventAcceptor terminatedAtSecondRecord() {
    return new SourceEventAcceptor() {
      @Override
      public void accept(List<RecordFleakData> records) {
        if (accepted.incrementAndGet() == 2) {
          throw new PipelineTerminatedException("Pipeline is terminated");
        }
      }

      @Override
      public void terminate() {}
    };
  }
}
