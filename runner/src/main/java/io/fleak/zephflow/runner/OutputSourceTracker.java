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
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Notes, during a run with step output, where each record a node outputs came from, and works out
 * {@link DagResult#outputSources} from that at the end. Lives only as long as the run.
 *
 * <p>Records are matched by object: the runner routes each output record on to the next node as is,
 * and commands must not mutate their inputs.
 */
final class OutputSourceTracker {

  /** A record in a node's output: the upstream whose records it came with, and its index there. */
  private record Place(String upstreamNodeId, int index) {}

  private final String sourceNodeId;
  private final int sourceEventCount;

  /** Per node, each record it output and where it sits in the node's output. */
  private final Map<String, Map<RecordFleakData, Place>> placesByNode = new HashMap<>();

  /** Per node and upstream, for each output record in order, where its input record sits. */
  private final Map<String, Map<String, List<Place>>> sourcesByNode = new HashMap<>();

  private final Set<String> nodesWithoutSources = new HashSet<>();

  OutputSourceTracker(String sourceNodeId, List<RecordFleakData> sourceEvents) {
    this.sourceNodeId = sourceNodeId;
    this.sourceEventCount = sourceEvents.size();
    Map<RecordFleakData, Place> places = new IdentityHashMap<>();
    for (int index = 0; index < sourceEvents.size(); index++) {
      places.putIfAbsent(sourceEvents.get(index), new Place(sourceNodeId, index));
    }
    placesByNode.put(sourceNodeId, places);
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
    Map<RecordFleakData, Place> places =
        placesByNode.computeIfAbsent(nodeId, k -> new IdentityHashMap<>());
    int start = sources.size();
    for (int index = 0; index < output.size(); index++) {
      places.putIfAbsent(output.get(index), new Place(upstreamNodeId, start + index));
    }
    if (!fits(output, inputs, outputCountsByInput)) {
      nodesWithoutSources.add(nodeId);
      sources.addAll(Collections.nCopies(output.size(), null));
      return;
    }
    Map<RecordFleakData, Place> upstreamPlaces =
        placesByNode.getOrDefault(upstreamNodeId, Map.of());
    for (int input = 0; input < inputs.size(); input++) {
      Place place = upstreamPlaces.get(inputs.get(input));
      sources.addAll(Collections.nCopies(outputCountsByInput[input], place));
    }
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
