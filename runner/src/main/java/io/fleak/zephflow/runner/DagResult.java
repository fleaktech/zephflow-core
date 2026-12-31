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
package io.fleak.zephflow.runner;

import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_TAG_COMMAND_NAME;
import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_TAG_NODE_ID;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.ScalarSinkCommand;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.NumberPrimitiveFleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.NodeExecutionException.FailedRecord;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import lombok.Data;
import org.apache.commons.collections4.CollectionUtils;

/** Created by bolei on 3/4/25 */
@Data
public class DagResult {
  Map<String, List<RecordFleakData>> outputEvents = new HashMap<>(); // exit_node -> output_events
  Map<String, Map<String, List<RecordFleakData>>> outputByStep = new HashMap<>();
  Map<String, Map<String, List<ErrorOutput>>> errorByStep = new HashMap<>();

  /**
   * With step output only: per node, for each record of its {@code outputByStep} flattened in
   * upstream order, the position of the input record it came from, in the node's input: each
   * upstream's flattened {@code outputByStep} records (the run's input events for the source)
   * joined in the node's upstream order. Null where a record has no single input. A node is left
   * out when it can't say, as one that works on its records as a group. See {@link
   * OutputSourceTracker}. Left out of the JSON when null, so a run without step output serializes
   * as it did before.
   */
  @JsonInclude(JsonInclude.Include.NON_NULL)
  Map<String, List<Integer>> outputSources;

  @JsonIgnore Map<String, ScalarSinkCommand.SinkResult> sinkResultMap = new HashMap<>();

  // First node failure seen during the run, tracked independently of the debug-only errorByStep so
  // the DLQ path can reliably fire regardless of runConfig. Null when the run had no failures.
  @JsonIgnore NodeFailure firstFailure;

  @JsonIgnore Map<String, Long> failedRecordsByNode = new LinkedHashMap<>();

  /** By sink: the failed records its destination could not take, whatever they hold. */
  @JsonIgnore Map<String, Long> undeliveredRecordsByNode = new LinkedHashMap<>();

  @JsonIgnore String sourceNodeId;
  @JsonIgnore List<FailedRecord> failedRecords = new ArrayList<>();

  @JsonIgnore
  Set<RecordFleakData> failedInputs = Collections.newSetFromMap(new IdentityHashMap<>());

  @JsonIgnore boolean failuresUnidentified;

  void consolidateSinkResult() {
    sinkResultMap.forEach(
        (s, sinkResult) -> {
          RecordFleakData sinkOutputEvent = sinkResultToOutputEvent(sinkResult);
          outputEvents.put(s, List.of(sinkOutputEvent));
        });
  }

  void handleNodeResult(
      Map<String, String> callingUserTag,
      String nodeId,
      String upstreamNodeId,
      String commandName,
      NoSourceDagRunner.DagRunConfig runConfig,
      List<RecordFleakData> output,
      List<ErrorOutput> failureEvents,
      DagRunCounters pipelineCounters) {
    if (CollectionUtils.isNotEmpty(failureEvents)) {
      recordFailure(
          nodeId, commandName, failureEvents.getFirst().errorMessage(), failureEvents.size());
      recordUndelivered(
          nodeId, failureEvents.stream().filter(ErrorOutput::destinationFailure).count());
      if (upstreamNodeId.equals(sourceNodeId)) {
        for (ErrorOutput failure : failureEvents) {
          if (failedInputs.add(failure.inputEvent())) {
            failedRecords.add(
                new FailedRecord(
                    failure.inputEvent(), nodeId, commandName, failure.errorMessage()));
          }
        }
      } else {
        failuresUnidentified = true;
      }
      Map<String, String> tags = new HashMap<>(callingUserTag);
      tags.put(METRIC_TAG_NODE_ID, nodeId);
      tags.put(METRIC_TAG_COMMAND_NAME, commandName);
      pipelineCounters.increaseErrorEventCounter(failureEvents.size(), tags);
    }
    if (runConfig.includeErrorByStep()) {
      recordDebugInfo(nodeId, upstreamNodeId, failureEvents, errorByStep, false);
    }
    if (runConfig.includeOutputByStep()) {
      // snapshot with deep copies: downstream commands may mutate events in place,
      // which would otherwise retroactively corrupt the recorded step outputs
      List<RecordFleakData> copies =
          output == null ? null : output.stream().map(RecordFleakData::deepCopy).toList();
      recordDebugInfo(nodeId, upstreamNodeId, copies, outputByStep, true);
    }
  }

  /**
   * Remembers the first node failure of the run, which later failures don't overwrite, and adds up
   * the failed records of each node.
   */
  void recordFailure(String nodeId, String commandName, String errorMessage, long failedRecords) {
    failedRecordsByNode.merge(nodeId, failedRecords, Long::sum);
    if (firstFailure == null) {
      firstFailure = new NodeFailure(nodeId, commandName, errorMessage);
    }
  }

  void recordUndelivered(String nodeId, long records) {
    if (records > 0) {
      undeliveredRecordsByNode.merge(nodeId, records, Long::sum);
    }
  }

  void recordUnidentifiedFailure(
      String nodeId, String commandName, String errorMessage, long failedRecords) {
    recordFailure(nodeId, commandName, errorMessage, failedRecords);
    failuresUnidentified = true;
  }

  boolean hasFailure() {
    return firstFailure != null;
  }

  List<FailedRecord> identifiedFailures() {
    return failuresUnidentified ? null : List.copyOf(failedRecords);
  }

  record NodeFailure(String nodeId, String commandName, String errorMessage) {}

  private <T> void recordDebugInfo(
      String currentNodeId,
      String upstreamNodeId,
      List<T> data,
      Map<String, Map<String, List<T>>> debugDataByStep,
      boolean allowEmptyList) {
    if (data == null) {
      return;
    }
    if (!allowEmptyList && data.isEmpty()) {
      return;
    }
    Map<String, List<T>> upstreamIdAndDebugInfo =
        debugDataByStep.computeIfAbsent(currentNodeId, k -> new LinkedHashMap<>());
    List<T> outputs =
        upstreamIdAndDebugInfo.computeIfAbsent(upstreamNodeId, uId -> new ArrayList<>());
    outputs.addAll(data);
  }

  static RecordFleakData sinkResultToOutputEvent(ScalarSinkCommand.SinkResult sinkResult) {
    Map<String, FleakData> payload = new HashMap<>();
    payload.put(
        "inputCount",
        new NumberPrimitiveFleakData(
            sinkResult.getInputCount(), NumberPrimitiveFleakData.NumberType.LONG));
    payload.put(
        "successCount",
        new NumberPrimitiveFleakData(
            sinkResult.getSuccessCount(), NumberPrimitiveFleakData.NumberType.LONG));
    return new RecordFleakData(payload);
  }
}
