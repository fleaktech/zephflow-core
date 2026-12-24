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
package io.fleak.zephflow.api;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.api.ScalarCommand.ProcessResult;
import io.fleak.zephflow.api.execution.RunObserver;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ScalarCommandTest {

  /** Gives two records for "split", fails on "fail" and "overflow", and passes anything else on. */
  private static class Splitter extends ScalarCommand {
    Splitter() {
      super("node", null, null, null);
    }

    @Override
    public String commandName() {
      return "splitter";
    }

    @Override
    protected ExecutionContext createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      return null;
    }

    @Override
    protected List<RecordFleakData> processOneEvent(
        RecordFleakData event, String callingUser, ExecutionContext context) {
      Object kind = event.unwrap().get("kind");
      if ("fail".equals(kind)) {
        throw new IllegalArgumentException("failed");
      }
      if ("overflow".equals(kind)) {
        throw new StackOverflowError();
      }
      return "split".equals(kind) ? List.of(event, event) : List.of(event);
    }
  }

  /**
   * Could release a record held from an earlier input, so says nothing of where records came from.
   */
  private static class HoldingSplitter extends Splitter implements EndOfInputFlushable {
    @Override
    public List<RecordFleakData> flushAtEndOfInput(String callingUser, ExecutionContext context) {
      return List.of();
    }
  }

  private static RecordFleakData record(String kind) {
    return (RecordFleakData) FleakData.wrap(Map.of("kind", kind));
  }

  @Test
  void countsEachInputsOutputRecordsAndLeavesTheCountsOutOfEquality() {
    RecordFleakData split = record("split");
    RecordFleakData keep = record("keep");

    ProcessResult result =
        new Splitter().process(List.of(split, record("fail"), keep), "user", null);

    assertArrayEquals(new int[] {2, 0, 1}, result.getOutputCountsByInput());
    assertEquals(new ProcessResult(List.of(split, split, keep), result.getFailureEvents()), result);
  }

  @Test
  void aCommandThatHoldsRecordsDoesNotCount() {
    ProcessResult result = new HoldingSplitter().process(List.of(record("keep")), "user", null);

    assertNull(result.getOutputCountsByInput());
  }

  @Test
  void anEventThatOverflowsTheStackFailsAloneAndTheNextOneIsProcessed() {
    RecordFleakData deep = record("overflow");
    RecordFleakData keep = record("keep");

    ProcessResult result = new Splitter().process(List.of(deep, keep), "user", null);

    assertEquals(List.of(keep), result.getOutput());
    assertEquals(
        List.of(
            new ErrorOutput(
                deep, "processing overflowed the stack; the record may nest too deeply")),
        result.getFailureEvents());
    assertArrayEquals(new int[] {0, 1}, result.getOutputCountsByInput());
  }

  @Test
  void anObserverSeesAnOverflowedEventAsFailed() {
    RecordFleakData deep = record("overflow");
    RunObserver observer = mock(RunObserver.class);
    when(observer.enabled()).thenReturn(true);
    Splitter command = new Splitter();
    command.runObserver = observer;

    command.process(List.of(deep), "user", null);

    verify(observer).scalarResult("node", deep, List.of(), true);
  }
}
