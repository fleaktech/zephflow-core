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

import io.fleak.zephflow.api.execution.EffectOutcome;
import io.fleak.zephflow.api.structure.RecordFleakData;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.NonNull;

/** Created by bolei on 2/14/24 */
public abstract class ScalarSinkCommand extends OperatorCommand {
  protected ScalarSinkCommand(
      String nodeId,
      JobContext jobContext,
      ConfigParser configParser,
      ConfigValidator configValidator) {
    super(nodeId, jobContext, configParser, configValidator);
  }

  /**
   * Write events to sink with explicit execution context.
   *
   * <p><b>Contract:</b> must NOT mutate the input {@code events} (or the records they contain) in
   * place. The DAG runner shares the same event objects across fan-out branches without copying, so
   * an in-place mutation here would corrupt what sibling branches see.
   *
   * @param events The events to write
   * @param callingUser The calling user ID
   * @param context The execution context (must be initialized via initialize())
   * @return The sink result
   */
  public abstract SinkResult writeToSink(
      List<RecordFleakData> events, @NonNull String callingUser, ExecutionContext context);

  /**
   * Called when the pipeline starts terminating, before it waits for the running batch and before
   * its final flush, possibly from a thread other than the writing one. From then on a write fails
   * instead of retrying or waiting for a destination that is down or stops answering, as a write at
   * close does, and does not outlast {@code deadline}. A later call may bring the deadline earlier.
   */
  public void prepareForTermination(Instant deadline) {
    // A sink whose writes already end on their own needs nothing here.
  }

  @Data
  @NoArgsConstructor
  @AllArgsConstructor
  public static class SinkResult {
    int inputCount;
    int successCount;
    List<ErrorOutput> failureEvents = new ArrayList<>();
    EffectOutcome effectOutcome;
    Throwable invocationFailure;

    /**
     * Failures of records that earlier writes handed over and a buffered flush sent with this one.
     * They are not failures of this write; the caller decides whom they belong to.
     */
    List<ErrorOutput> earlierWriteFailureEvents = new ArrayList<>();

    public SinkResult(int inputCount, int successCount, List<ErrorOutput> failureEvents) {
      this(inputCount, successCount, failureEvents, null, null);
    }

    public SinkResult(
        int inputCount, int successCount, List<ErrorOutput> failureEvents, EffectOutcome outcome) {
      this(inputCount, successCount, failureEvents, outcome, null);
    }

    public SinkResult(
        int inputCount,
        int successCount,
        List<ErrorOutput> failureEvents,
        EffectOutcome outcome,
        Throwable invocationFailure) {
      this(inputCount, successCount, failureEvents, outcome, invocationFailure, new ArrayList<>());
    }

    public void merge(SinkResult that) {
      this.inputCount += that.inputCount;
      this.successCount += that.successCount;
      this.failureEvents.addAll(that.failureEvents);
      this.earlierWriteFailureEvents.addAll(that.earlierWriteFailureEvents);
      if (that.invocationFailure != null) {
        if (this.invocationFailure == null) this.invocationFailure = that.invocationFailure;
        else if (this.invocationFailure != that.invocationFailure)
          this.invocationFailure.addSuppressed(that.invocationFailure);
      }
      if (that.effectOutcome != null) {
        this.effectOutcome =
            this.effectOutcome == null
                ? that.effectOutcome
                : this.effectOutcome.merge(that.effectOutcome);
      }
    }

    public long errorCount() {
      return inputCount - successCount;
    }
  }
}
