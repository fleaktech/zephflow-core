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

import static io.fleak.zephflow.lib.utils.JsonUtils.toJsonString;
import static io.fleak.zephflow.lib.utils.MiscUtils.*;
import static io.fleak.zephflow.runner.DagResult.sinkResultToOutputEvent;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.NumberPrimitiveFleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.api.structure.StringPrimitiveFleakData;
import io.fleak.zephflow.lib.commands.NodeExecutionException;
import io.fleak.zephflow.lib.commands.OperatorCommandRegistry;
import io.fleak.zephflow.lib.utils.JsonUtils;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.commons.collections4.MapUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.slf4j.MDC;

class NoSourceDagRunnerTest {

  private static final String CALLING_USER = "test-user";
  private static final String SOURCE_NODE_ID = "source";
  private static final String NODE_ID_1 = "node1";
  private static final String NODE_ID_2 = "node2";
  private static final String SINK_ID = "sink1";
  private static final String CMD_NAME_1 = "command1";
  private static final String CMD_NAME_2 = "command2";
  private static final String CMD_NAME_3 = "command3";
  private static final String SINK_CMD_NAME = "sinkCommand";

  private MetricClientProvider mockMetricProvider;
  private DagRunCounters mockCounters;
  private ScalarCommand mockScalarCmd1;
  private ScalarCommand mockScalarCmd2;
  private ScalarSinkCommand mockSinkCmd;
  private OperatorCommand mockUnsupportedCommand;

  // Captors remain the same
  private ArgumentCaptor<List<RecordFleakData>> eventListCaptor;
  private ArgumentCaptor<Map<String, String>> tagsCaptor;

  // Test subject
  private NoSourceDagRunner noSourceDagRunner;

  // Common test data
  private List<Edge> edgesFromSource;
  private List<RecordFleakData> inputEvents;
  private Map<String, String> callingUserTag;
  private NoSourceDagRunner.DagRunConfig runConfigIncludeAll;
  private NoSourceDagRunner.DagRunConfig runConfigExcludeSteps;

  // Helper method to create dummy RecordFleakData
  private RecordFleakData createEvent(String id) {
    return new RecordFleakData(Map.of("id", Objects.requireNonNull(FleakData.wrap(id))));
  }

  // Helper method to create dummy ErrorOutput
  private ErrorOutput createError(RecordFleakData event, String message) {
    return new ErrorOutput(event, message);
  }

  @BeforeEach
  void setUp() {
    // Initialize Mocks for dependencies and commands
    mockMetricProvider = mock(MetricClientProvider.class);
    mockCounters = mock(DagRunCounters.class);
    mockScalarCmd1 = mock(ScalarCommand.class);
    mockScalarCmd2 = mock(ScalarCommand.class);
    ScalarCommand mockScalarCmd3 = mock(ScalarCommand.class);
    mockSinkCmd = mock(ScalarSinkCommand.class);
    mockUnsupportedCommand = mock(OperatorCommand.class);

    //noinspection unchecked
    eventListCaptor = ArgumentCaptor.forClass(List.class);
    //noinspection unchecked
    tagsCaptor = ArgumentCaptor.forClass(Map.class);

    // Common setup for most tests
    edgesFromSource = List.of(Edge.builder().from(SOURCE_NODE_ID).to(NODE_ID_1).build());
    inputEvents = List.of(createEvent("event1"), createEvent("event2"));
    callingUserTag = getCallingUserTagAndEventTags(CALLING_USER, null);
    runConfigIncludeAll = new NoSourceDagRunner.DagRunConfig(true, true);
    runConfigExcludeSteps = new NoSourceDagRunner.DagRunConfig(false, false);

    // Default mock behavior for commands
    lenient().when(mockScalarCmd1.commandName()).thenReturn(CMD_NAME_1);
    lenient().when(mockScalarCmd2.commandName()).thenReturn(CMD_NAME_2);
    lenient().when(mockScalarCmd3.commandName()).thenReturn(CMD_NAME_3);
    lenient().when(mockSinkCmd.commandName()).thenReturn(SINK_CMD_NAME);
    lenient()
        .when(mockUnsupportedCommand.commandName())
        .thenReturn("unsupportedCmd"); // Name for unsupported

    // Mock initialize() to do nothing (it returns void now)
    ExecutionContext mockContext = mock(ExecutionContext.class);
    lenient().doNothing().when(mockScalarCmd1).initialize(any());
    lenient().doNothing().when(mockScalarCmd2).initialize(any());
    lenient().doNothing().when(mockScalarCmd3).initialize(any());
    lenient().doNothing().when(mockSinkCmd).initialize(any());

    // Mock getExecutionContext() to return a dummy ExecutionContext
    lenient().when(mockScalarCmd1.getExecutionContext()).thenReturn(mockContext);
    lenient().when(mockScalarCmd2.getExecutionContext()).thenReturn(mockContext);
    lenient().when(mockScalarCmd3.getExecutionContext()).thenReturn(mockContext);
    lenient().when(mockSinkCmd.getExecutionContext()).thenReturn(mockContext);

    lenient()
        .when(mockScalarCmd1.process(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
        .thenAnswer(
            invocation -> {
              List<RecordFleakData> events = invocation.getArgument(0);
              return new ScalarCommand.ProcessResult(
                  new ArrayList<>(events), Collections.emptyList());
            });
    lenient()
        .when(mockScalarCmd2.process(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
        .thenAnswer(
            invocation -> {
              List<RecordFleakData> events = invocation.getArgument(0);
              return new ScalarCommand.ProcessResult(
                  new ArrayList<>(events), Collections.emptyList());
            });
    lenient()
        .when(mockScalarCmd3.process(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
        .thenAnswer(
            invocation -> {
              List<RecordFleakData> events = invocation.getArgument(0);
              return new ScalarCommand.ProcessResult(
                  new ArrayList<>(events), Collections.emptyList());
            });
    lenient()
        .when(mockSinkCmd.writeToSink(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
        .thenAnswer(
            invocation -> {
              List<RecordFleakData> events = invocation.getArgument(0);
              return new ScalarSinkCommand.SinkResult(
                  events.size(), events.size(), Collections.emptyList());
            });

    // Clear MDC before each test
    MDC.clear();
  }

  // Removed setupDagNodes and setupDagEdges helpers as we now build real DAGs

  private Map<String, String> createNodeTags(String nodeId, String commandName) {
    Map<String, String> tags = new HashMap<>(callingUserTag);
    tags.put(METRIC_TAG_NODE_ID, nodeId);
    tags.put(METRIC_TAG_COMMAND_NAME, commandName);
    return tags;
  }

  // Helper to assert nested map structure for DagResult debug info (remains useful)
  private <T> void assertDebugInfo(
      Map<String, Map<String, List<T>>> debugMap,
      String currentNodeId,
      String upstreamNodeId,
      List<T> expectedData,
      String mapType) {
    assertTrue(
        debugMap.containsKey(currentNodeId),
        mapType + " should contain key for current node ID: " + currentNodeId);
    Map<String, List<T>> upstreamMap = debugMap.get(currentNodeId);
    assertTrue(
        upstreamMap.containsKey(upstreamNodeId),
        mapType
            + " for node "
            + currentNodeId
            + " should contain key for upstream node ID: "
            + upstreamNodeId);
    assertEquals(
        expectedData,
        upstreamMap.get(upstreamNodeId),
        mapType + " data mismatch for node " + currentNodeId + " from upstream " + upstreamNodeId);
  }

  @Nested
  @DisplayName("Run Method Tests")
  class RunTests {

    @Test
    @DisplayName("should process linear DAG (Scalar -> Sink) successfully")
    void run_shouldProcessLinearDagWithScalarAndSink_whenSuccessful() {

      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> sinkNode =
          Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(mockSinkCmd).build();
      List<Node<OperatorCommand>> nodes = List.of(node1, sinkNode);
      List<Edge> edges = List.of(Edge.builder().from(NODE_ID_1).to(SINK_ID).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges); // Create the real DAG

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      DagResult result = noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll);

      // Verify command processing
      verify(mockScalarCmd1)
          .process(eq(inputEvents), eq(CALLING_USER), any(ExecutionContext.class));
      verify(mockSinkCmd)
          .writeToSink(eventListCaptor.capture(), eq(CALLING_USER), any(ExecutionContext.class));
      assertEquals(
          inputEvents.size(),
          eventListCaptor.getValue().size(),
          "Sink received incorrect number of events");

      // Verify counter interactions
      verify(mockCounters)
          .increaseInputEventCounter(eq((long) inputEvents.size()), eq(callingUserTag));
      verify(mockCounters).startStopWatch();
      verify(mockCounters)
          .increaseOutputEventCounter(eq((long) inputEvents.size()), tagsCaptor.capture());
      assertEquals(
          createNodeTags(SINK_ID, SINK_CMD_NAME),
          tagsCaptor.getValue(),
          "Sink output counter tags mismatch");
      verify(mockCounters).stopStopWatch(eq(callingUserTag));
      verify(mockCounters, never()).increaseErrorEventCounter(anyLong(), anyMap());

      // Verify DagResult
      assertTrue(result.errorByStep.isEmpty(), "errorByStep should be empty");
      assertDebugInfo(result.outputByStep, NODE_ID_1, SOURCE_NODE_ID, inputEvents, "outputByStep");
      RecordFleakData expectedSinkSummary =
          new RecordFleakData(
              Map.of(
                  "inputCount",
                      new NumberPrimitiveFleakData(
                          inputEvents.size(), NumberPrimitiveFleakData.NumberType.LONG),
                  "successCount",
                      new NumberPrimitiveFleakData(
                          inputEvents.size(), NumberPrimitiveFleakData.NumberType.LONG)));
      assertDebugInfo(
          result.outputByStep, SINK_ID, NODE_ID_1, List.of(expectedSinkSummary), "outputByStep");
      assertTrue(result.outputEvents.containsKey(SINK_ID), "outputEvents should contain sink ID");
      assertEquals(
          List.of(expectedSinkSummary),
          result.outputEvents.get(SINK_ID),
          "Sink outputEvents content mismatch");
      assertEquals(
          1, result.outputEvents.size(), "outputEvents should only contain the terminal sink node");
      assertNull(MDC.get("callingUser"), "MDC callingUser should be cleared after run");
    }

    @Test
    @DisplayName("should process DAG ending in non-sink node")
    void run_shouldProcessDagEndingInNonSinkNode() {

      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> node2 =
          Node.<OperatorCommand>builder().id(NODE_ID_2).nodeContent(mockScalarCmd2).build();
      List<Node<OperatorCommand>> nodes = List.of(node1, node2);
      List<Edge> edges = List.of(Edge.builder().from(NODE_ID_1).to(NODE_ID_2).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges); // Create the real DAG

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      DagResult result = noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll);

      verify(mockScalarCmd1)
          .process(eq(inputEvents), eq(CALLING_USER), any(ExecutionContext.class));
      verify(mockScalarCmd2)
          .process(eventListCaptor.capture(), eq(CALLING_USER), any(ExecutionContext.class));
      assertEquals(inputEvents.size(), eventListCaptor.getValue().size());

      verify(mockCounters)
          .increaseOutputEventCounter(eq((long) inputEvents.size()), tagsCaptor.capture());
      assertEquals(
          createNodeTags(NODE_ID_2, CMD_NAME_2),
          tagsCaptor.getValue(),
          "Final node output counter tags mismatch");
      verify(mockCounters).stopStopWatch(eq(callingUserTag));
      verify(mockCounters, never()).increaseErrorEventCounter(anyLong(), anyMap());

      assertTrue(result.errorByStep.isEmpty(), "errorByStep should be empty");
      assertDebugInfo(result.outputByStep, NODE_ID_1, SOURCE_NODE_ID, inputEvents, "outputByStep");
      assertDebugInfo(result.outputByStep, NODE_ID_2, NODE_ID_1, inputEvents, "outputByStep");
      assertTrue(
          result.outputEvents.containsKey(NODE_ID_2), "outputEvents should contain final node ID");
      assertEquals(
          inputEvents,
          result.outputEvents.get(NODE_ID_2),
          "Final node outputEvents content mismatch");
      assertEquals(
          1, result.outputEvents.size(), "outputEvents should only contain the terminal node");
    }

    @Test
    @DisplayName("should process branching DAG (Source -> 1, Source -> 2; 1 -> Sink, 2 -> Sink)")
    void run_shouldProcessBranchingDag() {

      edgesFromSource = // Need edges from source to both starting nodes
          List.of(
              Edge.builder().from(SOURCE_NODE_ID).to(NODE_ID_1).build(),
              Edge.builder().from(SOURCE_NODE_ID).to(NODE_ID_2).build());

      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> node2 =
          Node.<OperatorCommand>builder().id(NODE_ID_2).nodeContent(mockScalarCmd2).build();
      Node<OperatorCommand> sinkNode =
          Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(mockSinkCmd).build();
      List<Node<OperatorCommand>> nodes = List.of(node1, node2, sinkNode);
      List<Edge> edges =
          List.of( // Edges within the compiled DAG part
              Edge.builder().from(NODE_ID_1).to(SINK_ID).build(),
              Edge.builder().from(NODE_ID_2).to(SINK_ID).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges); // Create the real DAG

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      DagResult result = noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll);

      verify(mockScalarCmd1)
          .process(eq(inputEvents), eq(CALLING_USER), any(ExecutionContext.class));
      verify(mockScalarCmd2)
          .process(eq(inputEvents), eq(CALLING_USER), any(ExecutionContext.class));
      verify(mockSinkCmd, times(2))
          .writeToSink(eventListCaptor.capture(), eq(CALLING_USER), any(ExecutionContext.class));
      assertEquals(inputEvents.size(), eventListCaptor.getAllValues().get(0).size());
      assertEquals(inputEvents.size(), eventListCaptor.getAllValues().get(1).size());

      verify(mockCounters)
          .increaseInputEventCounter(eq((long) inputEvents.size()), eq(callingUserTag));
      verify(mockCounters).startStopWatch();
      verify(mockCounters, times(2))
          .increaseOutputEventCounter(eq((long) inputEvents.size()), tagsCaptor.capture());
      Map<String, String> expectedSinkTags = createNodeTags(SINK_ID, SINK_CMD_NAME);
      long sinkTagCount =
          tagsCaptor.getAllValues().stream().filter(expectedSinkTags::equals).count();
      assertEquals(2, sinkTagCount, "Sink node output counter tags mismatch in captures");
      verify(mockCounters).stopStopWatch(eq(callingUserTag));
      verify(mockCounters, never()).increaseErrorEventCounter(anyLong(), anyMap());

      assertTrue(result.errorByStep.isEmpty(), "errorByStep should be empty");
      assertDebugInfo(result.outputByStep, NODE_ID_1, SOURCE_NODE_ID, inputEvents, "outputByStep");
      assertDebugInfo(result.outputByStep, NODE_ID_2, SOURCE_NODE_ID, inputEvents, "outputByStep");
      RecordFleakData expectedSinkSummary =
          new RecordFleakData(
              Map.of(
                  "inputCount",
                      new NumberPrimitiveFleakData(
                          inputEvents.size(), NumberPrimitiveFleakData.NumberType.LONG),
                  "successCount",
                      new NumberPrimitiveFleakData(
                          inputEvents.size(), NumberPrimitiveFleakData.NumberType.LONG)));
      assertDebugInfo(
          result.outputByStep, SINK_ID, NODE_ID_1, List.of(expectedSinkSummary), "outputByStep");
      assertDebugInfo(
          result.outputByStep, SINK_ID, NODE_ID_2, List.of(expectedSinkSummary), "outputByStep");
      assertTrue(result.outputEvents.containsKey(SINK_ID), "outputEvents should contain Sink ID");
      var sinkResult = new ScalarSinkCommand.SinkResult(4, 4, List.of());
      var sinkOutputEvent = sinkResultToOutputEvent(sinkResult);
      assertEquals(
          List.of(sinkOutputEvent),
          result.outputEvents.get(SINK_ID),
          "Sink outputEvents missing events");
      assertEquals(
          1, result.outputEvents.size(), "outputEvents should only contain the terminal sink node");
    }

    @Test
    @DisplayName("sink output counter should count successful writes, not events sent to the sink")
    void run_shouldCountOnlySuccessfulWritesAsSinkOutput() {
      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> sinkNode =
          Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(mockSinkCmd).build();
      Dag<OperatorCommand> compiledDag =
          new Dag<>(
              List.of(node1, sinkNode),
              List.of(Edge.builder().from(NODE_ID_1).to(SINK_ID).build()));

      when(mockSinkCmd.writeToSink(eq(inputEvents), eq(CALLING_USER), any(ExecutionContext.class)))
          .thenReturn(
              new ScalarSinkCommand.SinkResult(inputEvents.size(), 0, Collections.emptyList()));

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigExcludeSteps);

      verify(mockCounters).increaseOutputEventCounter(eq(0L), tagsCaptor.capture());
      assertEquals(
          createNodeTags(SINK_ID, SINK_CMD_NAME),
          tagsCaptor.getValue(),
          "Sink output counter tags mismatch");
      verify(mockCounters, never())
          .increaseOutputEventCounter(eq((long) inputEvents.size()), anyMap());
    }

    @Test
    @DisplayName("should handle empty input event list")
    void run_shouldHandleEmptyInputEventList() {

      inputEvents = Collections.emptyList();
      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      List<Node<OperatorCommand>> nodes = List.of(node1);
      List<Edge> edges = Collections.emptyList(); // No edges after node1
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges); // Create the real DAG

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      DagResult result = noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll);

      verify(mockScalarCmd1)
          .process(eq(Collections.emptyList()), eq(CALLING_USER), any(ExecutionContext.class));

      verify(mockCounters).increaseInputEventCounter(eq(0L), eq(callingUserTag));
      verify(mockCounters).startStopWatch();
      verify(mockCounters).increaseOutputEventCounter(eq(0L), tagsCaptor.capture());
      assertEquals(createNodeTags(NODE_ID_1, CMD_NAME_1), tagsCaptor.getValue());
      verify(mockCounters).stopStopWatch(eq(callingUserTag));
      verify(mockCounters, never()).increaseErrorEventCounter(anyLong(), anyMap());

      assertTrue(result.errorByStep.isEmpty(), "errorByStep should be empty for empty input");
      assertDebugInfo(
          result.outputByStep, NODE_ID_1, SOURCE_NODE_ID, Collections.emptyList(), "outputByStep");
      assertTrue(MapUtils.isEmpty(result.errorByStep));
      assertTrue(
          result.outputEvents.containsKey(NODE_ID_1), "outputEvents should contain final node ID");
      assertTrue(
          result.outputEvents.get(NODE_ID_1).isEmpty(),
          "outputEvents list for final node should be empty");
      assertEquals(
          1, result.outputEvents.size(), "outputEvents should only contain the terminal node");
    }

    @Test
    @DisplayName(
        "should throw IllegalArgumentException for multiple source node IDs in edgesFromSource")
    void run_shouldThrowExceptionForMultipleSourceIds() {

      edgesFromSource =
          List.of(
              Edge.builder().from(SOURCE_NODE_ID).to(NODE_ID_1).build(),
              Edge.builder().from("anotherSource").to(NODE_ID_2).build()); // Different 'from'

      // Create a minimal valid DAG for the constructor, even though it won't be used
      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> node2 =
          Node.<OperatorCommand>builder().id(NODE_ID_2).nodeContent(mockScalarCmd2).build();
      Dag<OperatorCommand> dummyDag = new Dag<>(List.of(node1, node2), Collections.emptyList());

      noSourceDagRunner =
          new NoSourceDagRunner(edgesFromSource, dummyDag, mockMetricProvider, mockCounters, false);

      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () -> noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll),
              "Should throw IllegalArgumentException for multiple source IDs");

      assertEquals(
          "Only single source DAG is supported but found 2 sources", exception.getMessage());
    }

    @Test
    @DisplayName("should throw IllegalStateException for unsupported command type")
    void run_shouldThrowExceptionForUnsupportedCommand() {

      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockUnsupportedCommand).build();
      List<Node<OperatorCommand>> nodes = List.of(node1);
      List<Edge> edges = Collections.emptyList(); // Node 1 is terminal
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges); // Create the real DAG

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      IllegalStateException exception =
          assertThrows(
              IllegalStateException.class,
              () -> noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll),
              "Should throw IllegalStateException for unsupported command");

      assertTrue(
          exception.getMessage().contains("encountered unsupported command"),
          "Exception message mismatch");
      assertTrue(
          exception.getMessage().contains(NODE_ID_1), "Exception message should contain node ID");
      assertTrue(
          exception.getMessage().contains("unsupportedCmd"),
          "Exception message should contain command name");

      verify(mockCounters)
          .increaseInputEventCounter(eq((long) inputEvents.size()), eq(callingUserTag));
      verify(mockCounters).startStopWatch();
      verify(mockCounters, never()).increaseOutputEventCounter(anyLong(), anyMap());
      verify(mockCounters, never()).increaseErrorEventCounter(anyLong(), anyMap());
    }
  }

  @Nested
  @DisplayName("Error Handling and DLQ Tests")
  class ErrorHandlingTests {

    @Test
    @DisplayName("should capture errors from ScalarCommand when useDlq=false")
    void run_shouldCaptureScalarCommandErrors_whenDlqFalse() {

      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> node2 =
          Node.<OperatorCommand>builder().id(NODE_ID_2).nodeContent(mockScalarCmd2).build();
      List<Node<OperatorCommand>> nodes = List.of(node1, node2);
      List<Edge> edges = List.of(Edge.builder().from(NODE_ID_1).to(NODE_ID_2).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges);

      RecordFleakData errorEvent = createEvent("errorEvent");
      List<RecordFleakData> successfulEvents = List.of(createEvent("successEvent"));
      List<ErrorOutput> errors = List.of(createError(errorEvent, "Scalar failed"));
      when(mockScalarCmd1.process(eq(inputEvents), eq(CALLING_USER), any(ExecutionContext.class)))
          .thenReturn(new ScalarCommand.ProcessResult(successfulEvents, errors));

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource,
              compiledDag,
              mockMetricProvider,
              mockCounters,
              false); // useDlq=false

      DagResult result = noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll);

      verify(mockScalarCmd2)
          .process(eq(successfulEvents), eq(CALLING_USER), any(ExecutionContext.class));
      verify(mockCounters)
          .increaseErrorEventCounter(eq((long) errors.size()), tagsCaptor.capture());
      assertEquals(createNodeTags(NODE_ID_1, CMD_NAME_1), tagsCaptor.getValue());
      verify(mockCounters).recordProcessingErrorSample("Scalar failed");
      verify(mockCounters)
          .increaseOutputEventCounter(eq((long) successfulEvents.size()), tagsCaptor.capture());
      assertEquals(createNodeTags(NODE_ID_2, CMD_NAME_2), tagsCaptor.getValue());
      assertFalse(result.errorByStep.isEmpty(), "errorByStep should not be empty");
      assertDebugInfo(result.errorByStep, NODE_ID_1, SOURCE_NODE_ID, errors, "errorByStep");
      assertDebugInfo(
          result.outputByStep, NODE_ID_1, SOURCE_NODE_ID, successfulEvents, "outputByStep");
      assertDebugInfo(result.outputByStep, NODE_ID_2, NODE_ID_1, successfulEvents, "outputByStep");
      assertTrue(
          result.outputEvents.containsKey(NODE_ID_2), "outputEvents should contain final node ID");
      assertEquals(
          successfulEvents,
          result.outputEvents.get(NODE_ID_2),
          "Final node outputEvents content mismatch");
    }

    @Test
    @DisplayName("should throw exception from ScalarCommand when useDlq=true")
    void run_shouldThrowExceptionFromScalarCommandErrors_whenDlqTrue() {

      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      List<Node<OperatorCommand>> nodes = List.of(node1);
      List<Edge> edges = Collections.emptyList(); // No edges needed as it should fail
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges);

      RecordFleakData errorEvent = createEvent("errorEvent");
      List<RecordFleakData> successfulEvents = List.of(createEvent("successEvent"));
      String errorMessage = "Scalar failed for DLQ";
      List<ErrorOutput> errors = List.of(createError(errorEvent, errorMessage));
      when(mockScalarCmd1.process(eq(inputEvents), eq(CALLING_USER), any(ExecutionContext.class)))
          .thenReturn(new ScalarCommand.ProcessResult(successfulEvents, errors));

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, true); // useDlq=true

      NodeExecutionException exception =
          assertThrows(
              NodeExecutionException.class,
              () -> noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll),
              "Should throw NodeExecutionException when useDlq=true and errors occur");
      assertEquals(errorMessage, exception.getMessage(), "Exception message mismatch");
      assertEquals(NODE_ID_1, exception.getNodeId(), "NodeId mismatch");
      assertEquals(CMD_NAME_1, exception.getCommandName(), "CommandName mismatch");
      assertInstanceOf(IllegalArgumentException.class, exception.getCause());
      // Failures are now counted during the isolated traversal; the DLQ throw fires at end of run.
      verify(mockCounters).increaseErrorEventCounter(eq((long) errors.size()), anyMap());
      verify(mockScalarCmd2, never()).process(anyList(), anyString(), any());
      verify(mockCounters).increaseInputEventCounter(anyLong(), anyMap());
      verify(mockCounters).startStopWatch();
    }

    @Test
    @DisplayName("should capture errors from ScalarSinkCommand when useDlq=false")
    void run_shouldCaptureSinkCommandErrors_whenDlqFalse() {
      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> sinkNode =
          Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(mockSinkCmd).build();
      List<Node<OperatorCommand>> nodes = List.of(node1, sinkNode);
      List<Edge> edges = List.of(Edge.builder().from(NODE_ID_1).to(SINK_ID).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges);

      int inputCount = inputEvents.size();
      int successCount = inputCount - 1;
      List<ErrorOutput> errors = List.of(createError(inputEvents.get(1), "Sink failed"));
      var sinkResult = new ScalarSinkCommand.SinkResult(inputCount, successCount, errors);
      when(mockSinkCmd.writeToSink(eq(inputEvents), eq(CALLING_USER), any(ExecutionContext.class)))
          .thenReturn(sinkResult);

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource,
              compiledDag,
              mockMetricProvider,
              mockCounters,
              false); // useDlq=false

      DagResult result = noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll);

      verify(mockCounters)
          .increaseErrorEventCounter(eq((long) errors.size()), tagsCaptor.capture());
      assertEquals(createNodeTags(SINK_ID, SINK_CMD_NAME), tagsCaptor.getValue());
      verify(mockCounters, never()).recordProcessingErrorSample(any());
      verify(mockCounters)
          .increaseOutputEventCounter(eq((long) successCount), tagsCaptor.capture());
      assertEquals(createNodeTags(SINK_ID, SINK_CMD_NAME), tagsCaptor.getValue());
      assertFalse(result.errorByStep.isEmpty(), "errorByStep should not be empty");
      assertDebugInfo(result.errorByStep, SINK_ID, NODE_ID_1, errors, "errorByStep");
      RecordFleakData expectedSinkSummary =
          new RecordFleakData(
              Map.of(
                  "inputCount",
                      new NumberPrimitiveFleakData(
                          inputCount, NumberPrimitiveFleakData.NumberType.LONG),
                  "successCount",
                      new NumberPrimitiveFleakData(
                          successCount, NumberPrimitiveFleakData.NumberType.LONG)));
      assertDebugInfo(
          result.outputByStep, SINK_ID, NODE_ID_1, List.of(expectedSinkSummary), "outputByStep");
      assertTrue(result.outputEvents.containsKey(SINK_ID), "outputEvents should contain sink ID");

      var outputEvent = sinkResultToOutputEvent(sinkResult);

      assertEquals(
          List.of(outputEvent),
          result.outputEvents.get(SINK_ID),
          "Sink outputEvents content mismatch");
    }

    @Test
    @DisplayName("should throw exception from ScalarSinkCommand when useDlq=true")
    void run_shouldThrowExceptionFromSinkCommandErrors_whenDlqTrue() {
      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> sinkNode =
          Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(mockSinkCmd).build();
      List<Node<OperatorCommand>> nodes = List.of(node1, sinkNode);
      List<Edge> edges = List.of(Edge.builder().from(NODE_ID_1).to(SINK_ID).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges);

      int inputCount = inputEvents.size();
      int successCount = inputCount - 1;
      String errorMessage = "Sink failed for DLQ";
      List<ErrorOutput> errors = List.of(createError(inputEvents.get(1), errorMessage));
      var sinkResult = new ScalarSinkCommand.SinkResult(inputCount, successCount, errors);
      when(mockSinkCmd.writeToSink(eq(inputEvents), eq(CALLING_USER), any(ExecutionContext.class)))
          .thenReturn(sinkResult);

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, true); // useDlq=true

      NodeExecutionException exception =
          assertThrows(
              NodeExecutionException.class,
              () -> noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll),
              "Should throw NodeExecutionException when useDlq=true and sink errors occur");
      assertEquals(errorMessage, exception.getMessage(), "Exception message mismatch");
      assertEquals(SINK_ID, exception.getNodeId(), "NodeId mismatch");
      assertEquals(SINK_CMD_NAME, exception.getCommandName(), "CommandName mismatch");
      assertInstanceOf(IllegalArgumentException.class, exception.getCause());
      // Failures are now counted during the isolated traversal; the DLQ throw fires at end of run.
      verify(mockCounters).increaseErrorEventCounter(eq((long) errors.size()), anyMap());
      verify(mockCounters).increaseInputEventCounter(anyLong(), anyMap());
      verify(mockCounters).startStopWatch();
    }

    @Test
    @DisplayName("should respect DagRunConfig for including errors when useDlq=false")
    void run_shouldRespectDagRunConfigForErrors_whenDlqFalse() {
      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      List<Node<OperatorCommand>> nodes = List.of(node1);
      List<Edge> edges = Collections.emptyList();
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges);

      List<ErrorOutput> errors = List.of(createError(createEvent("errorEvent"), "Scalar failed"));
      when(mockScalarCmd1.process(anyList(), anyString(), any()))
          .thenReturn(new ScalarCommand.ProcessResult(Collections.emptyList(), errors));

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource,
              compiledDag,
              mockMetricProvider,
              mockCounters,
              false); // useDlq=false

      DagResult result =
          noSourceDagRunner.run(
              inputEvents, CALLING_USER, runConfigExcludeSteps); // includeErrorByStep=false

      verify(mockCounters).increaseErrorEventCounter(eq((long) errors.size()), anyMap());
      assertTrue(
          result.errorByStep.isEmpty(),
          "errorByStep map should be empty when includeErrorByStep=false");
    }

    /**
     * Two branches of one input reach the same sink. The second write's flush returns a failure for
     * {@code earlierRecord}, as a buffered sink reports records of earlier writes.
     */
    private NoSourceDagRunner runnerWhoseSecondSinkWriteFailsAnEarlierRecord(
        Optional<RecordFleakData> earlierRecord) {
      when(mockScalarCmd2.process(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
          .thenAnswer(
              invocation ->
                  new ScalarCommand.ProcessResult(
                      List.of(createEvent("transformed")), Collections.emptyList()));
      List<List<RecordFleakData>> writes = new ArrayList<>();
      when(mockSinkCmd.writeToSink(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
          .thenAnswer(
              invocation -> {
                List<RecordFleakData> events = invocation.getArgument(0);
                writes.add(events);
                var result =
                    new ScalarSinkCommand.SinkResult(
                        events.size(), events.size(), Collections.emptyList());
                if (writes.size() == 2) {
                  RecordFleakData failed = earlierRecord.orElse(writes.getFirst().getFirst());
                  result.setEarlierWriteFailureEvents(
                      new ArrayList<>(List.of(createError(failed, "flush failed"))));
                }
                return result;
              });
      edgesFromSource =
          List.of(
              Edge.builder().from(SOURCE_NODE_ID).to(NODE_ID_1).build(),
              Edge.builder().from(SOURCE_NODE_ID).to(NODE_ID_2).build());
      List<Node<OperatorCommand>> nodes =
          List.of(
              Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build(),
              Node.<OperatorCommand>builder().id(NODE_ID_2).nodeContent(mockScalarCmd2).build(),
              Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(mockSinkCmd).build());
      List<Edge> edges =
          List.of(
              Edge.builder().from(NODE_ID_1).to(SINK_ID).build(),
              Edge.builder().from(NODE_ID_2).to(SINK_ID).build());
      return new NoSourceDagRunner(
          edgesFromSource, new Dag<>(nodes, edges), mockMetricProvider, mockCounters, true);
    }

    @Test
    void aFlushFailureOfARecordFromAnotherBranchOfTheSameInputFailsTheRun() {
      noSourceDagRunner = runnerWhoseSecondSinkWriteFailsAnEarlierRecord(Optional.empty());

      NodeExecutionException exception =
          assertThrows(
              NodeExecutionException.class,
              () -> noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll));

      assertEquals(SINK_ID, exception.getNodeId());
      assertEquals("flush failed", exception.getMessage());
    }

    @Test
    void aFlushFailureOfARecordFromAnEarlierInputDoesNotFailTheRun() {
      noSourceDagRunner =
          runnerWhoseSecondSinkWriteFailsAnEarlierRecord(Optional.of(createEvent("event1")));

      DagResult result = noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll);

      assertFalse(result.hasFailure());
    }

    private ScalarSinkCommand throwingSink(String commandName, RuntimeException toThrow) {
      ScalarSinkCommand sink = mock(ScalarSinkCommand.class);
      lenient().when(sink.commandName()).thenReturn(commandName);
      lenient().when(sink.getExecutionContext()).thenReturn(mock(ExecutionContext.class));
      lenient().doNothing().when(sink).initialize(any());
      lenient()
          .when(sink.writeToSink(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
          .thenAnswer(
              invocation -> {
                throw toThrow;
              });
      return sink;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("should isolate a failing branch so sibling branches still process (useDlq=false)")
    void run_shouldIsolateFailingBranch_whenDlqFalse(boolean compiled) {
      String sinkAId = "sinkA";
      String sinkBId = "sinkB";
      ScalarSinkCommand failingSink =
          throwingSink("failingSink", new RuntimeException("sink A blew up"));

      edgesFromSource =
          List.of(
              Edge.builder().from(SOURCE_NODE_ID).to(sinkAId).build(),
              Edge.builder().from(SOURCE_NODE_ID).to(sinkBId).build());
      List<Node<OperatorCommand>> nodes =
          List.of(
              Node.<OperatorCommand>builder().id(sinkAId).nodeContent(failingSink).build(),
              Node.<OperatorCommand>builder().id(sinkBId).nodeContent(mockSinkCmd).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, List.of());

      noSourceDagRunner =
          GeneratedCodeProbe.runner(
              compiled, edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      DagResult result = noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll);

      verify(mockSinkCmd).writeToSink(anyList(), eq(CALLING_USER), any(ExecutionContext.class));
      assertTrue(result.outputEvents.containsKey(sinkBId), "sibling sink B should have output");
      assertFalse(
          result.outputEvents.containsKey(sinkAId), "failing sink A should produce no output");
      verify(mockCounters).increaseErrorEventCounter(eq((long) inputEvents.size()), anyMap());
      verify(mockCounters, never()).recordProcessingErrorSample(any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("should isolate a deep branch failure without affecting sibling downstream")
    void run_shouldIsolateDeepBranchFailure(boolean compiled) {
      String sinkFailId = "sinkFail";
      String sinkGoodId = "sinkGood";
      ScalarSinkCommand failingSink =
          throwingSink("failingSink", new RuntimeException("deep sink blew up"));

      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      List<Node<OperatorCommand>> nodes =
          List.of(
              node1,
              Node.<OperatorCommand>builder().id(sinkFailId).nodeContent(failingSink).build(),
              Node.<OperatorCommand>builder().id(sinkGoodId).nodeContent(mockSinkCmd).build());
      List<Edge> edges =
          List.of(
              Edge.builder().from(NODE_ID_1).to(sinkFailId).build(),
              Edge.builder().from(NODE_ID_1).to(sinkGoodId).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges);

      noSourceDagRunner =
          GeneratedCodeProbe.runner(
              compiled, edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      DagResult result = noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll);

      verify(mockSinkCmd).writeToSink(anyList(), eq(CALLING_USER), any(ExecutionContext.class));
      assertTrue(result.outputEvents.containsKey(sinkGoodId), "sibling sink should have output");
      assertFalse(
          result.outputEvents.containsKey(sinkFailId), "failing sink should produce no output");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("should share event objects across fan-out branches without copying")
    void run_shouldShareEventsAcrossBranches_noCopy(boolean compiled) {
      // Data isolation across branches is guaranteed by the command contract (no in-place
      // mutation),
      // not by copying. This locks the zero-copy fan-out so a copy is never silently reintroduced.
      edgesFromSource =
          List.of(
              Edge.builder().from(SOURCE_NODE_ID).to(NODE_ID_1).build(),
              Edge.builder().from(SOURCE_NODE_ID).to(NODE_ID_2).build());
      List<Node<OperatorCommand>> nodes =
          List.of(
              Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build(),
              Node.<OperatorCommand>builder().id(NODE_ID_2).nodeContent(mockScalarCmd2).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, List.of());

      noSourceDagRunner =
          GeneratedCodeProbe.runner(
              compiled, edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll);

      ArgumentCaptor<List<RecordFleakData>> cap1 = ArgumentCaptor.forClass(List.class);
      ArgumentCaptor<List<RecordFleakData>> cap2 = ArgumentCaptor.forClass(List.class);
      verify(mockScalarCmd1).process(cap1.capture(), eq(CALLING_USER), any(ExecutionContext.class));
      verify(mockScalarCmd2).process(cap2.capture(), eq(CALLING_USER), any(ExecutionContext.class));

      assertSame(
          inputEvents.get(0),
          cap1.getValue().get(0),
          "fan-out must pass the original record instances (no copy)");
      assertSame(
          cap1.getValue().get(0),
          cap2.getValue().get(0),
          "both branches must share the same record instance");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("should run all branches then throw for DLQ when one branch fails (useDlq=true)")
    void run_shouldRunAllBranchesThenThrow_whenDlqTrue(boolean compiled) {
      String sinkFailId = "sinkFail";
      String sinkGoodId = "sinkGood";
      ScalarSinkCommand failingSink =
          throwingSink("failingSink", new RuntimeException("sink blew up"));

      edgesFromSource =
          List.of(
              Edge.builder().from(SOURCE_NODE_ID).to(sinkFailId).build(),
              Edge.builder().from(SOURCE_NODE_ID).to(sinkGoodId).build());
      List<Node<OperatorCommand>> nodes =
          List.of(
              Node.<OperatorCommand>builder().id(sinkFailId).nodeContent(failingSink).build(),
              Node.<OperatorCommand>builder().id(sinkGoodId).nodeContent(mockSinkCmd).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, List.of());

      noSourceDagRunner =
          GeneratedCodeProbe.runner(
              compiled,
              edgesFromSource,
              compiledDag,
              mockMetricProvider,
              mockCounters,
              true); // useDlq=true

      NodeExecutionException exception =
          assertThrows(
              NodeExecutionException.class,
              () -> noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll));

      // the sibling good sink still ran before the end-of-run DLQ throw
      verify(mockSinkCmd).writeToSink(anyList(), eq(CALLING_USER), any(ExecutionContext.class));
      assertEquals(sinkFailId, exception.getNodeId(), "throw should carry the failing node id");
    }

    @Test
    void aNodeFailureNamesNoneOfTheDriversText() throws Exception {
      String sinkFailId = "sinkFail";
      ScalarSinkCommand failingSink =
          throwingSink(
              "failingSink",
              IllegalStateException.class
                  .getConstructor(String.class)
                  .newInstance("Cannot connect to kafka-1.collector.internal.example:9092"));
      edgesFromSource = List.of(Edge.builder().from(SOURCE_NODE_ID).to(sinkFailId).build());
      Dag<OperatorCommand> compiledDag =
          new Dag<>(
              List.of(
                  Node.<OperatorCommand>builder().id(sinkFailId).nodeContent(failingSink).build()),
              List.of());
      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, true);

      NodeExecutionException exception =
          assertThrows(
              NodeExecutionException.class,
              () -> noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll));

      assertEquals(
          List.of(sinkFailId, "Processing the events failed"),
          List.of(exception.getNodeId(), exception.getMessage()));
    }

    @Test
    void anInitializationFailureNamesNoneOfTheDriversText() throws Exception {
      String sinkFailId = "sinkFail";
      ScalarSinkCommand failingSink = throwingSink("failingSink", new IllegalStateException());
      IllegalStateException clientFailure =
          IllegalStateException.class
              .getConstructor(String.class)
              .newInstance("Failed to construct kafka producer for kafka-1.internal:9092");
      doAnswer(
              invocation -> {
                throw clientFailure;
              })
          .when(failingSink)
          .initialize(any());
      edgesFromSource = List.of(Edge.builder().from(SOURCE_NODE_ID).to(sinkFailId).build());
      Dag<OperatorCommand> compiledDag =
          new Dag<>(
              List.of(
                  Node.<OperatorCommand>builder().id(sinkFailId).nodeContent(failingSink).build()),
              List.of());
      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, true);

      NodeExecutionException exception =
          assertThrows(
              NodeExecutionException.class,
              () -> noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll));

      assertEquals(
          List.of(sinkFailId, "Initialization failed"),
          List.of(exception.getNodeId(), exception.getMessage()));
    }

    @Test
    @DisplayName("should not visit the downstream of a node that threw")
    void run_shouldSkipDownstreamOfFailingNode() {
      when(mockScalarCmd1.process(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
          .thenThrow(new RuntimeException("node1 blew up"));

      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> sinkNode =
          Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(mockSinkCmd).build();
      Dag<OperatorCommand> compiledDag =
          new Dag<>(
              List.of(node1, sinkNode),
              List.of(Edge.builder().from(NODE_ID_1).to(SINK_ID).build()));

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      DagResult result = noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll);

      verify(mockSinkCmd, never()).writeToSink(anyList(), any(), any(ExecutionContext.class));
      assertFalse(
          result.outputEvents.containsKey(SINK_ID), "downstream of a failing node must be skipped");
      verify(mockCounters).increaseErrorEventCounter(eq((long) inputEvents.size()), anyMap());
      verify(mockCounters).recordProcessingErrorSample("node1 blew up");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("should route only successful records downstream on a partial node failure")
    void run_shouldRouteSuccessfulRecordsDownstreamOnPartialFailure(boolean compiled) {
      RecordFleakData good = createEvent("good");
      RecordFleakData bad = createEvent("bad");
      List<RecordFleakData> in = List.of(good, bad);
      when(mockScalarCmd1.process(eq(in), eq(CALLING_USER), any(ExecutionContext.class)))
          .thenReturn(
              new ScalarCommand.ProcessResult(
                  new ArrayList<>(List.of(good)), List.of(createError(bad, "boom"))));

      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> sinkNode =
          Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(mockSinkCmd).build();
      Dag<OperatorCommand> compiledDag =
          new Dag<>(
              List.of(node1, sinkNode),
              List.of(Edge.builder().from(NODE_ID_1).to(SINK_ID).build()));

      noSourceDagRunner =
          GeneratedCodeProbe.runner(
              compiled, edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      noSourceDagRunner.run(in, CALLING_USER, runConfigIncludeAll);

      ArgumentCaptor<List<RecordFleakData>> sinkInput = ArgumentCaptor.forClass(List.class);
      verify(mockSinkCmd)
          .writeToSink(sinkInput.capture(), eq(CALLING_USER), any(ExecutionContext.class));
      assertEquals(
          List.of(good), sinkInput.getValue(), "only successful records should reach downstream");
      verify(mockCounters).increaseErrorEventCounter(eq(1L), anyMap());
    }

    @Test
    @DisplayName("should not throw for DLQ when the run has no failures (useDlq=true)")
    void run_shouldNotThrowWhenNoFailure_whenDlqTrue() {
      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> sinkNode =
          Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(mockSinkCmd).build();
      Dag<OperatorCommand> compiledDag =
          new Dag<>(
              List.of(node1, sinkNode),
              List.of(Edge.builder().from(NODE_ID_1).to(SINK_ID).build()));

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, true); // useDlq=true

      DagResult result = noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll);

      assertTrue(result.outputEvents.containsKey(SINK_ID), "sink output should be present");
      verify(mockCounters, never()).increaseErrorEventCounter(anyLong(), anyMap());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("should attempt every failing branch and report the first failure (useDlq=true)")
    void run_shouldReportFirstFailure_whenMultipleBranchesFail_whenDlqTrue(boolean compiled) {
      String sinkAId = "sinkA";
      String sinkBId = "sinkB";
      ScalarSinkCommand failA = throwingSink("failA", new RuntimeException("A blew up"));
      ScalarSinkCommand failB = throwingSink("failB", new RuntimeException("B blew up"));

      edgesFromSource =
          List.of(
              Edge.builder().from(SOURCE_NODE_ID).to(sinkAId).build(),
              Edge.builder().from(SOURCE_NODE_ID).to(sinkBId).build());
      List<Node<OperatorCommand>> nodes =
          List.of(
              Node.<OperatorCommand>builder().id(sinkAId).nodeContent(failA).build(),
              Node.<OperatorCommand>builder().id(sinkBId).nodeContent(failB).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, List.of());

      noSourceDagRunner =
          GeneratedCodeProbe.runner(
              compiled,
              edgesFromSource,
              compiledDag,
              mockMetricProvider,
              mockCounters,
              true); // useDlq=true

      NodeExecutionException exception =
          assertThrows(
              NodeExecutionException.class,
              () -> noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll));

      assertEquals(sinkAId, exception.getNodeId(), "first branch's failure should be reported");
      assertEquals("A blew up", exception.getMessage(), "first failure message should be reported");
      // the second failing branch was still attempted despite the first failing
      verify(failB).writeToSink(anyList(), eq(CALLING_USER), any(ExecutionContext.class));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("downstream in-place mutation must not corrupt an upstream node's recorded output")
    void run_shouldSnapshotStepOutputBeforeDownstreamMutation(boolean compiled) {
      // A passes its records straight through; B mutates them in place. On a single-branch chain
      // the
      // runner does not copy between A and B, so the per-step output recording is what protects A's
      // recorded output from B's mutation.
      when(mockScalarCmd2.process(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
          .thenAnswer(
              invocation -> {
                List<RecordFleakData> events = invocation.getArgument(0);
                events.forEach(e -> e.getPayload().put("mutated", FleakData.wrap("yes")));
                return new ScalarCommand.ProcessResult(new ArrayList<>(events), List.of());
              });

      Node<OperatorCommand> nodeA =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> nodeB =
          Node.<OperatorCommand>builder().id(NODE_ID_2).nodeContent(mockScalarCmd2).build();
      Dag<OperatorCommand> compiledDag =
          new Dag<>(
              List.of(nodeA, nodeB), List.of(Edge.builder().from(NODE_ID_1).to(NODE_ID_2).build()));

      noSourceDagRunner =
          GeneratedCodeProbe.runner(
              compiled, edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      DagResult result = noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll);

      List<RecordFleakData> recordedA = result.outputByStep.get(NODE_ID_1).get(SOURCE_NODE_ID);
      recordedA.forEach(
          r ->
              assertFalse(
                  r.getPayload().containsKey("mutated"),
                  "upstream node's recorded output must not reflect a downstream mutation"));
    }
  }

  @Nested
  @DisplayName("Terminate Method Tests")
  class TerminateTests {

    @Test
    @DisplayName("should call terminate on all commands in the DAG")
    void terminate_shouldCallTerminateOnAllCommands() throws Exception {
      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> node2 =
          Node.<OperatorCommand>builder().id(NODE_ID_2).nodeContent(mockScalarCmd2).build();
      Node<OperatorCommand> sinkNode =
          Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(mockSinkCmd).build();
      List<Node<OperatorCommand>> nodes = List.of(node1, node2, sinkNode);
      List<Edge> edges =
          List.of( // Define some edges, structure doesn't matter for terminate
              Edge.builder().from(NODE_ID_1).to(NODE_ID_2).build(),
              Edge.builder().from(NODE_ID_2).to(SINK_ID).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges); // Create the real DAG

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      noSourceDagRunner.terminate();

      verify(mockScalarCmd1).terminate();
      verify(mockScalarCmd2).terminate();
      verify(mockSinkCmd).terminate();
    }

    @Test
    @DisplayName("should handle exceptions during command termination")
    void terminate_shouldHandleExceptionsDuringTermination() throws Exception {
      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> node2 =
          Node.<OperatorCommand>builder().id(NODE_ID_2).nodeContent(mockScalarCmd2).build();
      List<Node<OperatorCommand>> nodes = List.of(node1, node2);
      List<Edge> edges = List.of(Edge.builder().from(NODE_ID_1).to(NODE_ID_2).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges); // Create the real DAG

      doThrow(new RuntimeException("Terminate failed")).when(mockScalarCmd1).terminate();

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      assertDoesNotThrow(
          () -> noSourceDagRunner.terminate(), "Terminate should not throw exceptions upwards");
      verify(mockScalarCmd1).terminate(); // Called, but threw exception
      verify(mockScalarCmd2).terminate(); // Should still be called
    }
  }

  @Nested
  @DisplayName("DagRunConfig Output Tests")
  class DagRunConfigOutputTests {

    @Test
    @DisplayName("should include step output when configured")
    void run_shouldIncludeStepOutputWhenConfigured() {
      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> node2 =
          Node.<OperatorCommand>builder().id(NODE_ID_2).nodeContent(mockScalarCmd2).build();
      List<Node<OperatorCommand>> nodes = List.of(node1, node2);
      List<Edge> edges = List.of(Edge.builder().from(NODE_ID_1).to(NODE_ID_2).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges);

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      DagResult result =
          noSourceDagRunner.run(
              inputEvents, CALLING_USER, runConfigIncludeAll); // includeOutputByStep=true

      assertFalse(result.outputByStep.isEmpty(), "outputByStep should not be empty");
      assertDebugInfo(result.outputByStep, NODE_ID_1, SOURCE_NODE_ID, inputEvents, "outputByStep");
      assertDebugInfo(result.outputByStep, NODE_ID_2, NODE_ID_1, inputEvents, "outputByStep");
      assertTrue(
          result.outputEvents.containsKey(NODE_ID_2), "outputEvents should contain final node ID");
      assertEquals(
          inputEvents,
          result.outputEvents.get(NODE_ID_2),
          "Final node outputEvents content mismatch");
    }

    @Test
    @DisplayName("should exclude step output when configured")
    void run_shouldExcludeStepOutputWhenConfigured() {

      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> node2 =
          Node.<OperatorCommand>builder().id(NODE_ID_2).nodeContent(mockScalarCmd2).build();
      List<Node<OperatorCommand>> nodes = List.of(node1, node2);
      List<Edge> edges = List.of(Edge.builder().from(NODE_ID_1).to(NODE_ID_2).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges);

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      DagResult result = noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigExcludeSteps);

      assertTrue(
          result.outputByStep.isEmpty(),
          "outputByStep map should be empty when includeOutputByStep=false");
      assertTrue(
          result.outputEvents.containsKey(NODE_ID_2),
          "outputEvents should still contain final node ID");
      assertEquals(
          inputEvents,
          result.outputEvents.get(NODE_ID_2),
          "Final node outputEvents content mismatch");
    }

    @Test
    @DisplayName("step output snapshots should not be affected by downstream in-place mutation")
    void run_shouldSnapshotStepOutputAgainstDownstreamMutation() {
      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> node2 =
          Node.<OperatorCommand>builder().id(NODE_ID_2).nodeContent(mockScalarCmd2).build();
      List<Node<OperatorCommand>> nodes = List.of(node1, node2);
      List<Edge> edges = List.of(Edge.builder().from(NODE_ID_1).to(NODE_ID_2).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges);

      // node2 mutates the incoming events in place (like piimask) and returns the same instances
      when(mockScalarCmd2.process(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
          .thenAnswer(
              invocation -> {
                List<RecordFleakData> events = invocation.getArgument(0);
                for (RecordFleakData e : events) {
                  ((StringPrimitiveFleakData) e.getPayload().get("id")).setStringValue("[MASKED]");
                }
                return new ScalarCommand.ProcessResult(
                    new ArrayList<>(events), Collections.emptyList());
              });

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      DagResult result = noSourceDagRunner.run(inputEvents, CALLING_USER, runConfigIncludeAll);

      assertDebugInfo(
          result.outputByStep,
          NODE_ID_1,
          SOURCE_NODE_ID,
          List.of(createEvent("event1"), createEvent("event2")),
          "outputByStep");
      assertDebugInfo(
          result.outputByStep,
          NODE_ID_2,
          NODE_ID_1,
          List.of(createEvent("[MASKED]"), createEvent("[MASKED]")),
          "outputByStep");
    }

    @Test
    @DisplayName("should include sink output in outputEvents even when step output is excluded")
    void run_shouldIncludeSinkOutputInOutputEventsWhenStepOutputIsExcluded() {

      Node<OperatorCommand> node1 =
          Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build();
      Node<OperatorCommand> sinkNode =
          Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(mockSinkCmd).build();
      List<Node<OperatorCommand>> nodes = List.of(node1, sinkNode);
      List<Edge> edges = List.of(Edge.builder().from(NODE_ID_1).to(SINK_ID).build());
      Dag<OperatorCommand> compiledDag = new Dag<>(nodes, edges);

      noSourceDagRunner =
          new NoSourceDagRunner(
              edgesFromSource, compiledDag, mockMetricProvider, mockCounters, false);

      DagResult result =
          noSourceDagRunner.run(
              inputEvents, CALLING_USER, runConfigExcludeSteps); // includeOutputByStep=false

      assertTrue(result.outputByStep.isEmpty(), "outputByStep map should be empty");
      assertTrue(result.outputEvents.containsKey(SINK_ID), "outputEvents should contain sink ID");
      var sinkResult =
          new ScalarSinkCommand.SinkResult(inputEvents.size(), inputEvents.size(), List.of());
      var outputEvent = sinkResultToOutputEvent(sinkResult);
      assertEquals(
          List.of(outputEvent),
          result.outputEvents.get(SINK_ID),
          "Sink outputEvents content mismatch");
    }
  }

  @Test
  public void test() {
    OperatorCommand command =
        OperatorCommandRegistry.OPERATOR_COMMANDS
            .get("eval")
            .createCommand(
                NODE_ID_1,
                JobContext.builder()
                    .metricTags(
                        Map.of(
                            METRIC_TAG_SERVICE, "my_service",
                            METRIC_TAG_ENV, "my_env"))
                    .build());
    command.parseAndValidateArg(Map.of("expression", "$.abc"));
    noSourceDagRunner =
        new NoSourceDagRunner(
            edgesFromSource,
            new Dag<>(
                List.of(Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(command).build()),
                List.of()),
            new MetricClientProvider.NoopMetricClientProvider(),
            mockCounters,
            false);

    DagResult dagResult =
        noSourceDagRunner.run(
            List.of(((RecordFleakData) FleakData.wrap(Map.of()))),
            CALLING_USER,
            new NoSourceDagRunner.DagRunConfig(true, true));
    System.out.println(toJsonString(dagResult));

    assertTrue(dagResult.outputEvents.get(NODE_ID_1).isEmpty());
    assertTrue(dagResult.outputByStep.get(NODE_ID_1).get(SOURCE_NODE_ID).isEmpty());
    assertTrue(dagResult.errorByStep.isEmpty());
  }

  @Test
  void testParseAssertionDag() throws Exception {
    JobContext jobContext =
        JobContext.builder()
            .metricTags(Map.of(METRIC_TAG_SERVICE, "test_svc", METRIC_TAG_ENV, "test_env"))
            .build();

    List<AdjacencyListDagDefinition.DagNode> dagNodes =
        List.of(
            AdjacencyListDagDefinition.DagNode.builder()
                .id("parse")
                .commandName("parser")
                .config(
                    Map.of(
                        "targetField",
                        "__raw__",
                        "removeTargetField",
                        false,
                        "extractionConfig",
                        Map.of(
                            "type", "delimited_text",
                            "delimiter", "|",
                            "columns",
                                List.of(
                                    "Timestamp",
                                    "SourceIP",
                                    "DestIP",
                                    "Application",
                                    "Action",
                                    "BytesSent"))))
                .outputs(List.of("validate_action"))
                .build(),
            AdjacencyListDagDefinition.DagNode.builder()
                .id("validate_action")
                .commandName("assertion")
                .config(
                    Map.of(
                        "expression",
                        "in($.Action, array(\"ALLOW\", \"BLOCK\", \"DROP\", \"ALERT\"))"))
                .outputs(List.of())
                .build());

    AdjacencyListDagDefinition dagDefinition =
        AdjacencyListDagDefinition.builder().jobContext(jobContext).dag(dagNodes).build();

    DagCompiler dagCompiler = new DagCompiler(OperatorCommandRegistry.OPERATOR_COMMANDS);
    Dag<OperatorCommand> compiledDag = dagCompiler.compile(dagDefinition, false);

    List<Edge> edgesFromSource = new ArrayList<>();
    for (var node : compiledDag.getEntryNodes()) {
      edgesFromSource.add(Edge.builder().from("source").to(node.getId()).build());
    }

    DagRunCounters counters =
        DagRunCounters.createPipelineCounters(
            new MetricClientProvider.NoopMetricClientProvider(), jobContext.getMetricTags());

    noSourceDagRunner =
        new NoSourceDagRunner(
            edgesFromSource,
            compiledDag,
            new MetricClientProvider.NoopMetricClientProvider(),
            counters,
            false);

    List<RecordFleakData> inputEvents =
        List.of(
            new RecordFleakData(
                Map.of(
                    "__raw__",
                    new StringPrimitiveFleakData(
                        "2023-10-27 10:00:01|192.168.1.15|10.0.0.5|ALLOW|450"))),
            new RecordFleakData(
                Map.of(
                    "__raw__",
                    new StringPrimitiveFleakData(
                        "2023-10-27 10:00:02|192.168.1.22|10.0.0.8|BLOCK|0"))),
            new RecordFleakData(
                Map.of(
                    "__raw__",
                    new StringPrimitiveFleakData(
                        "2023-10-27 11:00:01|192.168.1.15|10.0.0.5|Facebook|ALLOW|450"))),
            new RecordFleakData(
                Map.of(
                    "__raw__",
                    new StringPrimitiveFleakData(
                        "2023-10-27 11:00:02|192.168.1.22|10.0.0.8|Gmail|BLOCK|0"))));

    DagResult dagResult =
        noSourceDagRunner.run(
            inputEvents, CALLING_USER, new NoSourceDagRunner.DagRunConfig(true, true));

    String expectedOutputEvents =
        """
        {"validate_action":[
          {"__raw__":"2023-10-27 11:00:01|192.168.1.15|10.0.0.5|Facebook|ALLOW|450","Timestamp":"2023-10-27 11:00:01","SourceIP":"192.168.1.15","DestIP":"10.0.0.5","Application":"Facebook","Action":"ALLOW","BytesSent":"450"},
          {"__raw__":"2023-10-27 11:00:02|192.168.1.22|10.0.0.8|Gmail|BLOCK|0","Timestamp":"2023-10-27 11:00:02","SourceIP":"192.168.1.22","DestIP":"10.0.0.8","Application":"Gmail","Action":"BLOCK","BytesSent":"0"}
        ]}""";

    String expectedOutputByStep =
        """
        {
          "parse":{"source":[
            {"__raw__":"2023-10-27 10:00:01|192.168.1.15|10.0.0.5|ALLOW|450","Timestamp":"2023-10-27 10:00:01","SourceIP":"192.168.1.15","DestIP":"10.0.0.5","Application":"ALLOW","Action":"450"},
            {"__raw__":"2023-10-27 10:00:02|192.168.1.22|10.0.0.8|BLOCK|0","Timestamp":"2023-10-27 10:00:02","SourceIP":"192.168.1.22","DestIP":"10.0.0.8","Application":"BLOCK","Action":"0"},
            {"__raw__":"2023-10-27 11:00:01|192.168.1.15|10.0.0.5|Facebook|ALLOW|450","Timestamp":"2023-10-27 11:00:01","SourceIP":"192.168.1.15","DestIP":"10.0.0.5","Application":"Facebook","Action":"ALLOW","BytesSent":"450"},
            {"__raw__":"2023-10-27 11:00:02|192.168.1.22|10.0.0.8|Gmail|BLOCK|0","Timestamp":"2023-10-27 11:00:02","SourceIP":"192.168.1.22","DestIP":"10.0.0.8","Application":"Gmail","Action":"BLOCK","BytesSent":"0"}
          ]},
          "validate_action":{"parse":[
            {"__raw__":"2023-10-27 11:00:01|192.168.1.15|10.0.0.5|Facebook|ALLOW|450","Timestamp":"2023-10-27 11:00:01","SourceIP":"192.168.1.15","DestIP":"10.0.0.5","Application":"Facebook","Action":"ALLOW","BytesSent":"450"},
            {"__raw__":"2023-10-27 11:00:02|192.168.1.22|10.0.0.8|Gmail|BLOCK|0","Timestamp":"2023-10-27 11:00:02","SourceIP":"192.168.1.22","DestIP":"10.0.0.8","Application":"Gmail","Action":"BLOCK","BytesSent":"0"}
          ]}
        }""";

    String expectedErrorByStep =
        """
        {"validate_action":{"parse":[
          {"inputEvent":{"__raw__":"2023-10-27 10:00:01|192.168.1.15|10.0.0.5|ALLOW|450","Timestamp":"2023-10-27 10:00:01","SourceIP":"192.168.1.15","DestIP":"10.0.0.5","Application":"ALLOW","Action":"450"},
           "errorMessage":"assertion 'in($.Action, array(\\"ALLOW\\", \\"BLOCK\\", \\"DROP\\", \\"ALERT\\"))' failed"},
          {"inputEvent":{"__raw__":"2023-10-27 10:00:02|192.168.1.22|10.0.0.8|BLOCK|0","Timestamp":"2023-10-27 10:00:02","SourceIP":"192.168.1.22","DestIP":"10.0.0.8","Application":"BLOCK","Action":"0"},
           "errorMessage":"assertion 'in($.Action, array(\\"ALLOW\\", \\"BLOCK\\", \\"DROP\\", \\"ALERT\\"))' failed"}
        ]}}""";

    assertEquals(
        JsonUtils.OBJECT_MAPPER.readTree(expectedOutputEvents),
        JsonUtils.OBJECT_MAPPER.readTree(toJsonString(dagResult.outputEvents)));
    assertEquals(
        JsonUtils.OBJECT_MAPPER.readTree(expectedOutputByStep),
        JsonUtils.OBJECT_MAPPER.readTree(toJsonString(dagResult.outputByStep)));
    assertEquals(
        JsonUtils.OBJECT_MAPPER.readTree(expectedErrorByStep),
        JsonUtils.OBJECT_MAPPER.readTree(toJsonString(dagResult.errorByStep)));
  }

  @Test
  void deliveryConfirmation_reachesOnlyInitializedCommitBarrierSinks() throws Exception {
    ScalarSinkCommand barrierSink =
        mock(ScalarSinkCommand.class, withSettings().extraInterfaces(CommitBarrierSink.class));
    ScalarSinkCommand idleBarrierSink =
        mock(ScalarSinkCommand.class, withSettings().extraInterfaces(CommitBarrierSink.class));
    when(barrierSink.isInitialized()).thenReturn(true);
    Dag<OperatorCommand> dag =
        new Dag<>(
            List.of(
                Node.<OperatorCommand>builder().id(NODE_ID_1).nodeContent(mockScalarCmd1).build(),
                Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(barrierSink).build(),
                Node.<OperatorCommand>builder().id(NODE_ID_2).nodeContent(idleBarrierSink).build()),
            List.of(
                Edge.builder().from(NODE_ID_1).to(SINK_ID).build(),
                Edge.builder().from(NODE_ID_1).to(NODE_ID_2).build()));
    noSourceDagRunner =
        new NoSourceDagRunner(edgesFromSource, dag, mockMetricProvider, mockCounters, false);

    noSourceDagRunner.deferDeliveryConfirmation();
    noSourceDagRunner.awaitDeliveryConfirmation();

    verify((CommitBarrierSink) barrierSink).deferDeliveryConfirmation();
    verify((CommitBarrierSink) idleBarrierSink).deferDeliveryConfirmation();
    verify((CommitBarrierSink) barrierSink).awaitDeliveryConfirmation();
    verify((CommitBarrierSink) idleBarrierSink, never()).awaitDeliveryConfirmation();
  }

  @Test
  void markDelivery_combinesTheMarksOfInitializedCommitBarrierSinks() throws Exception {
    ScalarSinkCommand barrierSink =
        mock(ScalarSinkCommand.class, withSettings().extraInterfaces(CommitBarrierSink.class));
    ScalarSinkCommand idleBarrierSink =
        mock(ScalarSinkCommand.class, withSettings().extraInterfaces(CommitBarrierSink.class));
    DeliveryCheck pending = mock(DeliveryCheck.class);
    when(barrierSink.isInitialized()).thenReturn(true);
    when(((CommitBarrierSink) barrierSink).markDelivery()).thenReturn(pending);
    Dag<OperatorCommand> dag =
        new Dag<>(
            List.of(
                Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(barrierSink).build(),
                Node.<OperatorCommand>builder().id(NODE_ID_2).nodeContent(idleBarrierSink).build()),
            List.of());
    noSourceDagRunner =
        new NoSourceDagRunner(edgesFromSource, dag, mockMetricProvider, mockCounters, false);

    assertSame(pending, noSourceDagRunner.markDelivery());

    verify((CommitBarrierSink) idleBarrierSink, never()).markDelivery();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void rejectedWrites_areTracedToTheRunInputAndTheSinkNodeWhenADlqIsConfigured(boolean useDlq) {
    ScalarSinkCommand barrierSink =
        mock(ScalarSinkCommand.class, withSettings().extraInterfaces(CommitBarrierSink.class));
    when(barrierSink.isInitialized()).thenReturn(true);
    when(barrierSink.commandName()).thenReturn(SINK_CMD_NAME);
    when(barrierSink.writeToSink(any(), any(), any()))
        .thenReturn(new ScalarSinkCommand.SinkResult(1, 1, List.of()));
    List<RecordFleakData> input = List.of((RecordFleakData) FleakData.wrap(Map.of("num", 1)));
    List<List<RecordFleakData>> attributed = new ArrayList<>();
    doAnswer(invocation -> attributed.add(invocation.getArgument(0)))
        .when((CommitBarrierSink) barrierSink)
        .attributeWritesTo(any());
    when(((CommitBarrierSink) barrierSink).takeRejectedWrites())
        .thenAnswer(
            invocation ->
                attributed.stream()
                    .map(
                        traced ->
                            new CommitBarrierSink.RejectedWrite(
                                traced, traced.getFirst(), "too large"))
                    .toList());
    Dag<OperatorCommand> dag =
        new Dag<>(
            List.of(Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(barrierSink).build()),
            List.of());
    noSourceDagRunner =
        new NoSourceDagRunner(
            List.of(Edge.builder().from(SOURCE_NODE_ID).to(SINK_ID).build()),
            dag,
            mockMetricProvider,
            mockCounters,
            useDlq);
    noSourceDagRunner.deferDeliveryConfirmation();

    noSourceDagRunner.run(input, "test_user", new NoSourceDagRunner.DagRunConfig(false, false));

    List<SourceEventAcceptor.RejectedInput> rejected = noSourceDagRunner.takeRejectedInputs();
    assertEquals(useDlq ? 1 : 0, rejected.size());
    if (useDlq) {
      assertSame(input, rejected.getFirst().input());
      assertSame(input.getFirst(), rejected.getFirst().written());
      assertEquals(
          List.of(SINK_ID, "too large"),
          List.of(rejected.getFirst().nodeId(), rejected.getFirst().errorMessage()));
    }
  }

  @Test
  void rejectedWrites_cannotBeTakenOnceTheSinksAreClosed() {
    ScalarSinkCommand barrierSink =
        mock(ScalarSinkCommand.class, withSettings().extraInterfaces(CommitBarrierSink.class));
    when(barrierSink.isInitialized()).thenReturn(true);
    when(barrierSink.commandName()).thenReturn(SINK_CMD_NAME);
    Dag<OperatorCommand> dag =
        new Dag<>(
            List.of(Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(barrierSink).build()),
            List.of());
    noSourceDagRunner =
        new NoSourceDagRunner(
            List.of(Edge.builder().from(SOURCE_NODE_ID).to(SINK_ID).build()),
            dag,
            mockMetricProvider,
            mockCounters,
            true);

    noSourceDagRunner.terminate();

    assertThrows(DeliveryNotConfirmedException.class, noSourceDagRunner::takeRejectedInputs);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void deliveryConfirmation_failureNamesTheSinkNode(boolean compiled) throws Exception {
    ScalarSinkCommand barrierSink =
        mock(ScalarSinkCommand.class, withSettings().extraInterfaces(CommitBarrierSink.class));
    when(barrierSink.isInitialized()).thenReturn(true);
    when(barrierSink.commandName()).thenReturn(SINK_CMD_NAME);
    IllegalStateException notAcknowledged = new IllegalStateException("not acknowledged");
    doThrow(notAcknowledged).when((CommitBarrierSink) barrierSink).awaitDeliveryConfirmation();
    Dag<OperatorCommand> dag =
        new Dag<>(
            List.of(Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(barrierSink).build()),
            List.of());
    noSourceDagRunner =
        GeneratedCodeProbe.runner(
            compiled,
            List.of(Edge.builder().from(SOURCE_NODE_ID).to(SINK_ID).build()),
            dag,
            mockMetricProvider,
            mockCounters,
            false);

    DeliveryNotConfirmedException thrown =
        assertThrows(
            DeliveryNotConfirmedException.class, noSourceDagRunner::awaitDeliveryConfirmation);

    assertEquals(SINK_ID, thrown.getNodeId());
    assertSame(notAcknowledged, thrown.getCause());
  }

  private ScalarCommand scalarFailing(String commandName, ErrorOutput... failures) {
    ScalarCommand command = mock(ScalarCommand.class);
    when(command.commandName()).thenReturn(commandName);
    when(command.getExecutionContext()).thenReturn(mock(ExecutionContext.class));
    Set<RecordFleakData> failed = Collections.newSetFromMap(new IdentityHashMap<>());
    Arrays.stream(failures).map(ErrorOutput::inputEvent).forEach(failed::add);
    when(command.process(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
        .thenAnswer(
            invocation -> {
              List<RecordFleakData> events = invocation.getArgument(0);
              return new ScalarCommand.ProcessResult(
                  new ArrayList<>(events.stream().filter(e -> !failed.contains(e)).toList()),
                  List.of(failures));
            });
    return command;
  }

  private ScalarCommand scalarThrowing(String commandName) {
    ScalarCommand command = mock(ScalarCommand.class);
    when(command.commandName()).thenReturn(commandName);
    when(command.getExecutionContext()).thenReturn(mock(ExecutionContext.class));
    when(command.process(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
        .thenThrow(new RuntimeException(commandName + " blew up"));
    return command;
  }

  private ScalarSinkCommand sinkFailingOnWrite(int write, ErrorOutput failure, boolean earlier) {
    ScalarSinkCommand sink = mock(ScalarSinkCommand.class);
    when(sink.commandName()).thenReturn(SINK_CMD_NAME);
    when(sink.getExecutionContext()).thenReturn(mock(ExecutionContext.class));
    int[] writes = {0};
    when(sink.writeToSink(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
        .thenAnswer(
            invocation -> {
              List<RecordFleakData> events = invocation.getArgument(0);
              if (++writes[0] != write) {
                return new ScalarSinkCommand.SinkResult(
                    events.size(), events.size(), Collections.emptyList());
              }
              if (earlier) {
                var result =
                    new ScalarSinkCommand.SinkResult(
                        events.size(), events.size(), Collections.emptyList());
                result.setEarlierWriteFailureEvents(new ArrayList<>(List.of(failure)));
                return result;
              }
              return new ScalarSinkCommand.SinkResult(
                  events.size(), events.size() - 1, List.of(failure));
            });
    return sink;
  }

  private static Node<OperatorCommand> node(String id, OperatorCommand command) {
    return Node.<OperatorCommand>builder().id(id).nodeContent(command).build();
  }

  private static Edge edge(String from, String to) {
    return Edge.builder().from(from).to(to).build();
  }

  private NodeExecutionException runToFailure(
      boolean compiled,
      List<Edge> fromSource,
      List<Node<OperatorCommand>> nodes,
      List<Edge> edges,
      List<RecordFleakData> input) {
    NoSourceDagRunner runner =
        GeneratedCodeProbe.runner(
            compiled, fromSource, new Dag<>(nodes, edges), mockMetricProvider, mockCounters, true);
    return assertThrows(
        NodeExecutionException.class, () -> runner.run(input, CALLING_USER, runConfigIncludeAll));
  }

  private static void assertFailedRecords(
      List<NodeExecutionException.FailedRecord> expected, NodeExecutionException thrown) {
    assertEquals(expected, thrown.getFailedRecords());
    for (int i = 0; i < expected.size(); i++) {
      assertSame(expected.get(i).record(), thrown.getFailedRecords().get(i).record());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void failuresFromCallsFedBySourceCarryEachRecordsFailure(boolean compiled) {
    RecordFleakData r0 = createEvent("r0");
    RecordFleakData r1 = createEvent("r1");
    RecordFleakData r2 = createEvent("r2");
    List<RecordFleakData> input = List.of(r0, r1, r2);

    NodeExecutionException oneNode =
        runToFailure(
            compiled,
            List.of(edge(SOURCE_NODE_ID, NODE_ID_1)),
            List.of(
                node(
                    NODE_ID_1,
                    scalarFailing(CMD_NAME_1, createError(r2, "m2"), createError(r1, "m1")))),
            List.of(),
            input);
    assertEquals(NODE_ID_1, oneNode.getNodeId());
    assertEquals("m2", oneNode.getMessage());
    assertFailedRecords(
        List.of(
            new NodeExecutionException.FailedRecord(r2, NODE_ID_1, CMD_NAME_1, "m2"),
            new NodeExecutionException.FailedRecord(r1, NODE_ID_1, CMD_NAME_1, "m1")),
        oneNode);

    NodeExecutionException twoNodes =
        runToFailure(
            compiled,
            List.of(edge(SOURCE_NODE_ID, NODE_ID_1), edge(SOURCE_NODE_ID, NODE_ID_2)),
            List.of(
                node(
                    NODE_ID_1,
                    scalarFailing(CMD_NAME_1, createError(r2, "a2"), createError(r1, "a1"))),
                node(
                    NODE_ID_2,
                    scalarFailing(CMD_NAME_2, createError(r0, "b0"), createError(r1, "b1")))),
            List.of(),
            input);
    assertEquals(NODE_ID_1, twoNodes.getNodeId());
    assertEquals("a2", twoNodes.getMessage());
    assertFailedRecords(
        List.of(
            new NodeExecutionException.FailedRecord(r2, NODE_ID_1, CMD_NAME_1, "a2"),
            new NodeExecutionException.FailedRecord(r1, NODE_ID_1, CMD_NAME_1, "a1"),
            new NodeExecutionException.FailedRecord(r0, NODE_ID_2, CMD_NAME_2, "b0")),
        twoNodes);

    NodeExecutionException claimed =
        runToFailure(
            compiled,
            List.of(edge(SOURCE_NODE_ID, NODE_ID_1), edge(SOURCE_NODE_ID, SINK_ID)),
            List.of(
                node(NODE_ID_1, scalarFailing(CMD_NAME_1)),
                node(SINK_ID, sinkFailingOnWrite(2, createError(r1, "flush failed"), true))),
            List.of(edge(NODE_ID_1, SINK_ID)),
            input);
    assertEquals(SINK_ID, claimed.getNodeId());
    assertEquals("flush failed", claimed.getMessage());
    assertFailedRecords(
        List.of(
            new NodeExecutionException.FailedRecord(r1, SINK_ID, SINK_CMD_NAME, "flush failed")),
        claimed);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void failureFurtherDownCarriesNoRecords(boolean compiled) {
    RecordFleakData r0 = createEvent("r0");
    RecordFleakData r1 = createEvent("r1");
    List<RecordFleakData> input = List.of(r0, r1);

    NodeExecutionException alone =
        runToFailure(
            compiled,
            List.of(edge(SOURCE_NODE_ID, NODE_ID_1)),
            List.of(
                node(NODE_ID_1, scalarFailing(CMD_NAME_1)),
                node(SINK_ID, sinkFailingOnWrite(1, createError(r1, "sink failed"), false))),
            List.of(edge(NODE_ID_1, SINK_ID)),
            input);
    assertEquals(SINK_ID, alone.getNodeId());
    assertNull(alone.getFailedRecords());

    NodeExecutionException withFirstHopFailure =
        runToFailure(
            compiled,
            List.of(edge(SOURCE_NODE_ID, NODE_ID_1)),
            List.of(
                node(NODE_ID_1, scalarFailing(CMD_NAME_1, createError(r0, "first hop"))),
                node(SINK_ID, sinkFailingOnWrite(1, createError(r1, "sink failed"), false))),
            List.of(edge(NODE_ID_1, SINK_ID)),
            input);
    assertEquals(NODE_ID_1, withFirstHopFailure.getNodeId());
    assertNull(withFirstHopFailure.getFailedRecords());

    NodeExecutionException diamond =
        runToFailure(
            compiled,
            List.of(edge(SOURCE_NODE_ID, NODE_ID_1), edge(SOURCE_NODE_ID, SINK_ID)),
            List.of(
                node(NODE_ID_1, scalarFailing(CMD_NAME_1)),
                node(SINK_ID, sinkFailingOnWrite(1, createError(r1, "sink failed"), false))),
            List.of(edge(NODE_ID_1, SINK_ID)),
            input);
    assertEquals(SINK_ID, diamond.getNodeId());
    assertNull(diamond.getFailedRecords());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void invocationFailureCarriesNoRecords(boolean compiled) {
    RecordFleakData r0 = createEvent("r0");
    RecordFleakData r1 = createEvent("r1");
    List<RecordFleakData> input = List.of(r0, r1);

    NodeExecutionException thrown =
        runToFailure(
            compiled,
            List.of(edge(SOURCE_NODE_ID, NODE_ID_1)),
            List.of(node(NODE_ID_1, scalarThrowing(CMD_NAME_1))),
            List.of(),
            input);
    assertEquals(NODE_ID_1, thrown.getNodeId());
    assertNull(thrown.getFailedRecords());

    ScalarSinkCommand throwingSink = mock(ScalarSinkCommand.class);
    when(throwingSink.commandName()).thenReturn(SINK_CMD_NAME);
    when(throwingSink.getExecutionContext()).thenReturn(mock(ExecutionContext.class));
    when(throwingSink.writeToSink(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
        .thenThrow(new RuntimeException("sink blew up"));
    NodeExecutionException nested =
        runToFailure(
            compiled,
            List.of(edge(SOURCE_NODE_ID, NODE_ID_1)),
            List.of(
                node(NODE_ID_1, scalarFailing(CMD_NAME_1, createError(r1, "eval failed"))),
                node(SINK_ID, throwingSink)),
            List.of(edge(NODE_ID_1, SINK_ID)),
            input);
    assertEquals(NODE_ID_1, nested.getNodeId());
    assertEquals("eval failed", nested.getMessage());
    assertNull(nested.getFailedRecords());

    ScalarCommand flushing =
        mock(ScalarCommand.class, withSettings().extraInterfaces(EndOfInputFlushable.class));
    when(flushing.commandName()).thenReturn(CMD_NAME_1);
    when(flushing.getExecutionContext()).thenReturn(mock(ExecutionContext.class));
    when(flushing.isInitialized()).thenReturn(true);
    when(flushing.process(anyList(), eq(CALLING_USER), any(ExecutionContext.class)))
        .thenReturn(
            new ScalarCommand.ProcessResult(
                new ArrayList<>(List.of(r0)), List.of(createError(r1, "eval failed"))));
    when(((EndOfInputFlushable) flushing)
            .flushAtEndOfInput(eq(CALLING_USER), any(ExecutionContext.class)))
        .thenThrow(new RuntimeException("flush blew up"));
    NoSourceDagRunner flushRunner =
        new NoSourceDagRunner(
            List.of(edge(SOURCE_NODE_ID, NODE_ID_1)),
            new Dag<>(List.of(node(NODE_ID_1, flushing)), List.of()),
            mockMetricProvider,
            mockCounters,
            true);
    NodeExecutionException flushFailure =
        assertThrows(
            NodeExecutionException.class,
            () -> flushRunner.run(input, CALLING_USER, runConfigIncludeAll, true));
    assertEquals("eval failed", flushFailure.getMessage());
    assertNull(flushFailure.getFailedRecords());
  }

  record UnconfirmedDelivery(String nodeId, String reason) {}

  @Test
  void markDelivery_failsOnceTheSinksAreClosed() throws Exception {
    ScalarSinkCommand barrierSink =
        mock(ScalarSinkCommand.class, withSettings().extraInterfaces(CommitBarrierSink.class));
    AtomicBoolean initialized = new AtomicBoolean(true);
    when(barrierSink.isInitialized()).thenAnswer(invocation -> initialized.get());
    doAnswer(
            invocation -> {
              initialized.set(false);
              return null;
            })
        .when(barrierSink)
        .terminate();
    Dag<OperatorCommand> dag =
        new Dag<>(
            List.of(Node.<OperatorCommand>builder().id(SINK_ID).nodeContent(barrierSink).build()),
            List.of());
    noSourceDagRunner =
        new NoSourceDagRunner(
            List.of(Edge.builder().from(SOURCE_NODE_ID).to(SINK_ID).build()),
            dag,
            mockMetricProvider,
            mockCounters,
            false);
    noSourceDagRunner.terminate();

    DeliveryNotConfirmedException thrown =
        assertThrows(DeliveryNotConfirmedException.class, noSourceDagRunner::markDelivery);

    assertEquals(
        new UnconfirmedDelivery(SINK_ID, "The sink was closed"),
        new UnconfirmedDelivery(thrown.getNodeId(), thrown.getCause().getMessage()));
  }
}
