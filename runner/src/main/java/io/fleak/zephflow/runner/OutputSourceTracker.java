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

import io.fleak.zephflow.api.structure.RecordFleakData;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Notes, during a run with step output, where each record a node outputs came from, and works out
 * {@link DagResult#outputSources} from that at the end. Lives only as long as the run.
 *
 * <p>Records are placed by position, not by object: the same record object can reach a node through
 * two branches, or be output twice. The runner routes depth first, handing each batch a node
 * outputs to every node downstream before that node outputs another; so a node's inputs are the
 * batch its upstream output last, as the same list, or, for a not-matched filter, the records of it
 * that no sibling filter kept, in order.
 */
final class OutputSourceTracker {

  /** A record in a node's output: the upstream whose records it came with, and its index there. */
  private record Place(String upstreamNodeId, int index) {}

  /** A batch a node output: the list it routed on, and where its first record sits. */
  private record Batch(List<RecordFleakData> output, Place first) {
    Place place(int index) {
      return new Place(first.upstreamNodeId(), first.index() + index);
    }
  }

  private final String sourceNodeId;
  private final int sourceEventCount;

  /** Per node, the batch it output last. */
  private final Map<String, Batch> lastBatchByNode = new HashMap<>();

  /** Per node and upstream, for each output record in order, where its input record sits. */
  private final Map<String, Map<String, List<Place>>> sourcesByNode = new HashMap<>();

  private final Set<String> nodesWithoutSources = new HashSet<>();

  OutputSourceTracker(String sourceNodeId, List<RecordFleakData> sourceEvents) {
    this.sourceNodeId = sourceNodeId;
    this.sourceEventCount = sourceEvents.size();
    lastBatchByNode.put(sourceNodeId, new Batch(sourceEvents, new Place(sourceNodeId, 0)));
  }

  /**
   * Notes a node's output for one batch of {@code inputs}. {@code outputCountsByInput} says how
   * many output records each input gave, as {@code ScalarCommand.ProcessResult} does; null, as for
   * a sink or a flush, leaves the node out.
   */
  void record(
      String nodeId,
      String upstreamNodeId,
      List<RecordFleakData> output,
      List<RecordFleakData> inputs,
      int[] outputCountsByInput) {
    List<Place> sources =
        sourcesByNode
            .computeIfAbsent(nodeId, k -> new LinkedHashMap<>())
            .computeIfAbsent(upstreamNodeId, k -> new ArrayList<>());
    lastBatchByNode.put(nodeId, new Batch(output, new Place(upstreamNodeId, sources.size())));
    Batch inputBatch = lastBatchByNode.get(upstreamNodeId);
    int[] positions =
        inputBatch == null || !fits(output, inputs, outputCountsByInput)
            ? null
            : positionsIn(inputBatch.output(), inputs);
    if (positions == null) {
      nodesWithoutSources.add(nodeId);
      sources.addAll(Collections.nCopies(output.size(), null));
      return;
    }
    for (int input = 0; input < inputs.size(); input++) {
      sources.addAll(
          Collections.nCopies(outputCountsByInput[input], inputBatch.place(positions[input])));
    }
  }

  /**
   * Where each of {@code inputs} sits in {@code batch}: the same list, or records of it in order,
   * matched as objects; null when they are neither.
   */
  private static int[] positionsIn(List<RecordFleakData> batch, List<RecordFleakData> inputs) {
    int[] positions = new int[inputs.size()];
    int at = 0;
    for (int input = 0; input < inputs.size(); input++) {
      if (batch == inputs) {
        positions[input] = input;
        continue;
      }
      while (at < batch.size() && batch.get(at) != inputs.get(input)) {
        at++;
      }
      if (at == batch.size()) {
        return null;
      }
      positions[input] = at++;
    }
    return positions;
  }

  private static boolean fits(
      List<RecordFleakData> output, List<RecordFleakData> inputs, int[] outputCountsByInput) {
    if (inputs == null
        || outputCountsByInput == null
        || outputCountsByInput.length != inputs.size()) {
      return false;
    }
    int total = 0;
    for (int count : outputCountsByInput) {
      if (count < 0) {
        return false;
      }
      total += count;
    }
    return total == output.size();
  }

  /** Each node's sources as positions in its input; {@code outputByStep} gives the group sizes. */
  Map<String, List<Integer>> outputSources(
      Map<String, Map<String, List<RecordFleakData>>> outputByStep) {
    Map<String, Groups> groupsByNode = new HashMap<>();
    Map<String, List<Integer>> outputSources = new HashMap<>();
    sourcesByNode.forEach(
        (nodeId, sourcesByUpstream) -> {
          if (nodesWithoutSources.contains(nodeId)) {
            return;
          }
          List<Integer> positions = new ArrayList<>();
          int inputStart = 0;
          for (Map.Entry<String, List<Place>> entry : sourcesByUpstream.entrySet()) {
            String upstreamNodeId = entry.getKey();
            Groups groups =
                groupsByNode.computeIfAbsent(
                    upstreamNodeId,
                    id ->
                        id.equals(sourceNodeId)
                            ? new Groups(Map.of(), sourceEventCount)
                            : Groups.of(outputByStep.getOrDefault(id, Map.of())));
            for (Place place : entry.getValue()) {
              positions.add(
                  place == null
                      ? null
                      : inputStart
                          + groups.starts().getOrDefault(place.upstreamNodeId(), 0)
                          + place.index());
            }
            inputStart += groups.size();
          }
          outputSources.put(nodeId, Collections.unmodifiableList(positions));
        });
    return outputSources;
  }

  /** Where each upstream's group starts in a node's flattened output, and the output's size. */
  private record Groups(Map<String, Integer> starts, int size) {
    static Groups of(Map<String, List<RecordFleakData>> outputByUpstream) {
      Map<String, Integer> starts = new HashMap<>();
      int size = 0;
      for (Map.Entry<String, List<RecordFleakData>> group : outputByUpstream.entrySet()) {
        starts.put(group.getKey(), size);
        size += group.getValue().size();
      }
      return new Groups(starts, size);
    }
  }
}
