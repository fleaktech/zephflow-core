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

import io.fleak.zephflow.api.execution.ExecutionProgressStoppedException;
import io.fleak.zephflow.api.execution.ExecutionStoppedException;
import io.fleak.zephflow.api.execution.RunObserver;
import io.fleak.zephflow.api.structure.RecordFleakData;
import java.util.ArrayList;
import java.util.List;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public abstract class ScalarCommand extends OperatorCommand {

  /** The failure of an event whose processing overflowed the stack, most likely by nesting. */
  protected static final String STACK_OVERFLOW =
      "processing overflowed the stack; the record may nest too deeply";

  protected final void observeResult(
      RecordFleakData input, List<RecordFleakData> outputs, boolean failed) {
    if (runObserver != null) {
      RunObserver.observe(
          runObserver, observer -> observer.scalarResult(nodeId, input, outputs, failed));
    }
  }

  protected ScalarCommand(
      String nodeId,
      JobContext jobContext,
      ConfigParser configParser,
      ConfigValidator configValidator) {
    super(nodeId, jobContext, configParser, configValidator);
  }

  /**
   * Process events with explicit execution context.
   *
   * <p><b>Contract:</b> must NOT mutate the input {@code events} (or the records they contain) in
   * place. Return new records or pass inputs through unchanged. The DAG runner shares the same
   * event objects across fan-out branches without copying, so an in-place mutation would corrupt
   * what sibling branches see. This applies to overrides of both this method and {@link
   * #processOneEvent}.
   *
   * @param events The events to process
   * @param callingUser The calling user ID
   * @param context The execution context (must be initialized via initialize())
   * @return The process result
   */
  public ProcessResult process(
      List<RecordFleakData> events, String callingUser, ExecutionContext context) {
    ProcessResult processResult = new ProcessResult();
    // A command that holds records until a flush may release them with a later input, so its
    // output records need not come from the input they were returned with.
    int[] outputCounts = this instanceof EndOfInputFlushable ? null : new int[events.size()];
    processResult.outputCountsByInput = outputCounts;
    try {
      int nextIndex = 0;
      for (RecordFleakData event : events) {
        int index = nextIndex++;
        executionCheckpoint();
        List<RecordFleakData> oneOutput;
        try {
          oneOutput = processOneEvent(event, callingUser, context);
          processResult.output.addAll(oneOutput);
          if (outputCounts != null) {
            outputCounts[index] = oneOutput.size();
          }
        } catch (ExecutionStoppedException e) {
          throw e;
        } catch (Exception e) {
          ErrorOutput errorOutput = new ErrorOutput(event, e.getMessage());
          if (executionHooks == null) log.debug("process failure: {}", errorOutput, e);
          else
            log.debug(
                "Bounded record processing failed at node {}: {}",
                nodeId,
                e.getClass().getSimpleName());
          processResult.failureEvents.add(errorOutput);
          oneOutput = null;
        } catch (StackOverflowError e) {
          // A record too deep for a recursive walk fails alone instead of ending the process
          log.debug("Stack overflow at node {}", nodeId, e);
          processResult.failureEvents.add(new ErrorOutput(event, STACK_OVERFLOW));
          oneOutput = null;
        }
        observeResult(event, oneOutput == null ? List.of() : oneOutput, oneOutput == null);
        executionCheckpoint();
      }
    } catch (ExecutionStoppedException stopped) {
      throw new ExecutionProgressStoppedException(
          stopped, processResult.output, processResult.failureEvents);
    }
    return processResult;
  }

  /**
   * Process a single event. Subclasses should implement this method.
   *
   * <p><b>Contract:</b> must NOT mutate the input {@code event} in place. Either return a new
   * {@link RecordFleakData} or pass the input through unchanged. The DAG runner shares the same
   * event objects across fan-out branches without copying, so an in-place mutation here would
   * corrupt what sibling branches see.
   *
   * @param event The event to process
   * @param callingUser The calling user ID
   * @param context The execution context
   * @return List of output events (may be empty for filtering, or multiple for flattening)
   * @throws Exception if processing fails
   */
  protected abstract List<RecordFleakData> processOneEvent(
      RecordFleakData event, String callingUser, ExecutionContext context) throws Exception;

  @Data
  @NoArgsConstructor
  public static class ProcessResult {
    List<RecordFleakData> output = new ArrayList<>();
    List<ErrorOutput> failureEvents = new ArrayList<>();
    Throwable invocationFailure;

    /**
     * For each processed input, in order, how many records of {@link #output} came from it: the
     * output holds each input's records together, in input order. Null when the command does not
     * say, as one that holds records until a flush or one that overrides {@link #process} without
     * filling it in. Left out of equality, so results compare as they did before it existed.
     */
    @EqualsAndHashCode.Exclude @ToString.Exclude int[] outputCountsByInput;

    public ProcessResult(
        List<RecordFleakData> output,
        List<ErrorOutput> failureEvents,
        Throwable invocationFailure) {
      this.output = output;
      this.failureEvents = failureEvents;
      this.invocationFailure = invocationFailure;
    }

    public ProcessResult(List<RecordFleakData> output, List<ErrorOutput> failureEvents) {
      this(output, failureEvents, null);
    }
  }
}
