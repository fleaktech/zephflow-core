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
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.ScalarSinkCommand;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.NumberPrimitiveFleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.NodeExecutionException.FailedRecord;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import lombok.Data;
import lombok.EqualsAndHashCode;
import org.apache.commons.collections4.CollectionUtils;

/** Created by bolei on 3/4/25 */
@Data
public class DagResult {
  Map<String, List<RecordFleakData>> outputEvents = new HashMap<>(); // exit_node -> output_events
  Map<String, Map<String, List<RecordFleakData>>> outputByStep = new HashMap<>();
  Map<String, Map<String, List<ErrorOutput>>> errorByStep = new HashMap<>();

  /**
   * Per node, for each record of its {@code outputByStep} flattened in upstream order, the position
   * of the input record it came from: in the node's input, each upstream's flattened {@code
   * outputByStep} records (the run's input events for the source) joined in the node's upstream
   * order. Null where a record has no single input. A node is left out when it can't say, as one
   * that works on its records as a group. Filled with {@code outputByStep}, by {@link
   * #consolidateOutputSources}.
   */
  Map<String, List<Integer>> outputSources = new HashMap<>();

  // Working state for outputSources, kept out of equality: two runs of the same records are equal
  // though the record objects these maps are keyed by differ.

  /**
   * Per node, each record it output (the routed object) and where it sits in {@code outputByStep}.
   */
  @JsonIgnore @EqualsAndHashCode.Exclude
  Map<String, Map<RecordFleakData, RecordPlace>> placesByNode = new HashMap<>();

  /** Per node and upstream, for each output record in order, where its input record sits. */
  @JsonIgnore @EqualsAndHashCode.Exclude
  Map<String, Map<String, List<RecordPlace>>> sourcesByStep = new HashMap<>();

  @JsonIgnore @EqualsAndHashCode.Exclude Set<String> nodesWithoutSources = new HashSet<>();

  @JsonIgnore @EqualsAndHashCode.Exclude int sourceEventCount;

  @JsonIgnore Map<String, ScalarSinkCommand.SinkResult> sinkResultMap = new HashMap<>();

  // First node failure seen during the run, tracked independently of the debug-only errorByStep so
  // the DLQ path can reliably fire regardless of runConfig. Null when the run had no failures.
  @JsonIgnore NodeFailure firstFailure;

  @JsonIgnore Map<String, Long> failedRecordsByNode = new LinkedHashMap<>();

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

  /** Records a node's result without saying where its records came from. */
  void handleNodeResult(
      Map<String, String> callingUserTag,
      String nodeId,
      String upstreamNodeId,
      String commandName,
      NoSourceDagRunner.DagRunConfig runConfig,
      List<RecordFleakData> output,
      List<ErrorOutput> failureEvents,
      DagRunCounters pipelineCounters) {
    handleNodeResult(
        callingUserTag,
        nodeId,
        upstreamNodeId,
        commandName,
        runConfig,
        output,
        failureEvents,
        pipelineCounters,
        null,
        null);
  }

  /**
   * Records a node's result. {@code inputs} are the records the node processed and {@code
   * sourceIndexes}, one per output record, the index in {@code inputs} of the one it came from;
   * both null when the node can't say.
   */
  void handleNodeResult(
      Map<String, String> callingUserTag,
      String nodeId,
      String upstreamNodeId,
      String commandName,
      NoSourceDagRunner.DagRunConfig runConfig,
      List<RecordFleakData> output,
      List<ErrorOutput> failureEvents,
      DagRunCounters pipelineCounters,
      List<RecordFleakData> inputs,
      List<Integer> sourceIndexes) {
    if (CollectionUtils.isNotEmpty(failureEvents)) {
      recordFailure(
          nodeId, commandName, failureEvents.getFirst().errorMessage(), failureEvents.size());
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
      recordSources(nodeId, upstreamNodeId, output, inputs, sourceIndexes);
    }
  }

  /** Where the run's input events sit, so the nodes they go into can name them as sources. */
  void recordSourceEvents(List<RecordFleakData> events) {
    sourceEventCount = events.size();
    Map<RecordFleakData, RecordPlace> places = new IdentityHashMap<>();
    for (int index = 0; index < events.size(); index++) {
      places.putIfAbsent(events.get(index), new RecordPlace(sourceNodeId, index));
    }
    placesByNode.put(sourceNodeId, places);
  }

  /**
   * Notes where each output record sits, so a downstream node can name it as a source, and where
   * the input record it came from sits. Records are matched by object: the runner routes each
   * output record on to the next node as is.
   */
  private void recordSources(
      String nodeId,
      String upstreamNodeId,
      List<RecordFleakData> output,
      List<RecordFleakData> inputs,
      List<Integer> sourceIndexes) {
    if (output == null) {
      return;
    }
    List<RecordPlace> sources =
        sourcesByStep
            .computeIfAbsent(nodeId, k -> new LinkedHashMap<>())
            .computeIfAbsent(upstreamNodeId, k -> new ArrayList<>());
    Map<RecordFleakData, RecordPlace> places =
        placesByNode.computeIfAbsent(nodeId, k -> new IdentityHashMap<>());
    int start = sources.size();
    boolean isKnown =
        inputs != null && sourceIndexes != null && sourceIndexes.size() == output.size();
    if (!isKnown) {
      nodesWithoutSources.add(nodeId);
    }
    Map<RecordFleakData, RecordPlace> upstreamPlaces = placesByNode.get(upstreamNodeId);
    for (int index = 0; index < output.size(); index++) {
      places.putIfAbsent(output.get(index), new RecordPlace(upstreamNodeId, start + index));
      Integer source = isKnown ? sourceIndexes.get(index) : null;
      RecordFleakData input =
          source == null || source < 0 || source >= inputs.size() ? null : inputs.get(source);
      sources.add(input == null || upstreamPlaces == null ? null : upstreamPlaces.get(input));
    }
  }

  /** Turns the sources noted during the run into positions in each node's input, as described. */
  void consolidateOutputSources() {
    sourcesByStep.forEach(
        (nodeId, sourcesByUpstream) -> {
          if (nodesWithoutSources.contains(nodeId)) {
            return;
          }
          List<Integer> positions = new ArrayList<>();
          int offset = 0;
          for (Map.Entry<String, List<RecordPlace>> entry : sourcesByUpstream.entrySet()) {
            String upstreamNodeId = entry.getKey();
            for (RecordPlace place : entry.getValue()) {
              positions.add(place == null ? null : offset + flatPosition(upstreamNodeId, place));
            }
            offset += outputCount(upstreamNodeId);
          }
          outputSources.put(nodeId, Collections.unmodifiableList(positions));
        });
  }

  /** A record's position in its node's output, every upstream's records joined in order. */
  private int flatPosition(String nodeId, RecordPlace place) {
    if (nodeId.equals(sourceNodeId)) {
      return place.index();
    }
    int offset = 0;
    for (Map.Entry<String, List<RecordFleakData>> group :
        outputByStep.getOrDefault(nodeId, Map.of()).entrySet()) {
      if (Objects.equals(group.getKey(), place.upstreamNodeId())) {
        return offset + place.index();
      }
      offset += group.getValue().size();
    }
    return offset + place.index();
  }

  private int outputCount(String nodeId) {
    if (nodeId.equals(sourceNodeId)) {
      return sourceEventCount;
    }
    return outputByStep.getOrDefault(nodeId, Map.of()).values().stream().mapToInt(List::size).sum();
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

  /** A record in a node's output: the upstream whose records it came with, and its index there. */
  record RecordPlace(String upstreamNodeId, int index) {}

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
