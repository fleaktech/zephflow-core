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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.NodeExecutionException;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.dlq.DlqWriterFactory;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.InOrder;
import org.mockito.MockedStatic;

class SimpleSourceCommandTest {

  // Test implementation of SimpleSourceCommand
  private static class TestSimpleSourceCommand extends SimpleSourceCommand<SerializedEvent> {
    private final String commandName;
    private final SourceExecutionContext<SerializedEvent> testExecutionContext;
    DlqWriter sampleWriter;

    TestSimpleSourceCommand(
        String nodeId,
        JobContext jobContext,
        ConfigParser configParser,
        ConfigValidator configValidator,
        String commandName,
        SourceExecutionContext<SerializedEvent> testExecutionContext) {
      super(nodeId, jobContext, configParser, configValidator);
      this.commandName = commandName;
      this.testExecutionContext = testExecutionContext;
    }

    @Override
    public String commandName() {
      return commandName;
    }

    @Override
    public SourceType sourceType() {
      return SourceType.BATCH;
    }

    @Override
    protected SourceExecutionContext<SerializedEvent> createExecutionContext(
        MetricClientProvider metricClientProvider,
        JobContext jobContext,
        CommandConfig commandConfig,
        String nodeId) {
      return testExecutionContext;
    }

    @Override
    DlqWriter createSampleWriter(JobContext.DlqConfig dlqConfig, String keyPrefix) {
      return sampleWriter == null ? super.createSampleWriter(dlqConfig, keyPrefix) : sampleWriter;
    }
  }

  private static final String TEST_NODE_ID = "testNode";
  private static final String TEST_COMMAND_NAME = "testCommand";
  private static final Map<String, Object> TEST_CONFIG = Map.of("k", "test-config");
  private static final byte[] JSON = "{\"a\":1}".getBytes();
  private static final RecordFleakData RECORD = (RecordFleakData) FleakData.wrap(Map.of("a", 1));
  private static final byte[] NOT_JSON = "test data".getBytes();
  private static final String SAMPLE_KEY_PREFIX = "dev/pipeline/deployment/run";

  private JobContext mockJobContext;
  private ConfigParser mockConfigParser;
  private ConfigValidator mockConfigValidator;
  private Fetcher<SerializedEvent> mockFetcher;
  private RawDataEncoder<SerializedEvent> mockEncoder;
  private Fetcher.Committer mockCommitter;
  private SourceEventAcceptor mockSourceEventAcceptor;
  private MetricClientProvider mockMetricClientProvider;
  private DlqWriter mockDlqWriter;
  private TestSimpleSourceCommand command;
  private CommandConfig mockCommandConfig;
  private FleakCounter dataSizeCounter;
  private FleakCounter inputEventCounter;
  private FleakCounter deserializeFailureCounter;
  private CommitStrategy mockCommitStrategy;
  private SourceExecutionContext<SerializedEvent> testExecutionContext;

  @BeforeEach
  void setUp() {
    mockJobContext = mock(JobContext.class);
    mockConfigParser = mock(ConfigParser.class);
    mockConfigValidator = mock(ConfigValidator.class);
    mockFetcher = mock();
    RawDataConverter<SerializedEvent> rawDataConverter =
        new MessageDecodingConverter(
            Decodings.uncompressed(Decodings.JSON_OBJECT), MessageDecodingConverter.Unit.MESSAGE);
    mockEncoder = mock();
    mockSourceEventAcceptor = mock(SourceEventAcceptor.class);
    mockMetricClientProvider = mock(MetricClientProvider.class);
    mockDlqWriter = mock(DlqWriter.class);
    mockCommandConfig = mock(CommandConfig.class);
    mockCommitter = mock(Fetcher.Committer.class);
    dataSizeCounter = mock();
    inputEventCounter = mock();
    deserializeFailureCounter = mock();
    mockCommitStrategy = mock(CommitStrategy.class);

    when(mockFetcher.committer()).thenReturn(mockCommitter);
    when(mockFetcher.commitStrategy()).thenReturn(mockCommitStrategy);

    testExecutionContext =
        new SourceExecutionContext<>(
            mockFetcher,
            rawDataConverter,
            mockEncoder,
            dataSizeCounter,
            inputEventCounter,
            deserializeFailureCounter,
            mockDlqWriter);

    when(mockConfigParser.parseConfig(TEST_CONFIG)).thenReturn(mockCommandConfig);
    command =
        new TestSimpleSourceCommand(
            TEST_NODE_ID,
            mockJobContext,
            mockConfigParser,
            mockConfigValidator,
            TEST_COMMAND_NAME,
            testExecutionContext);
    command.parseAndValidateArg(TEST_CONFIG);
  }

  @Test
  void testParseAndValidateArg() {
    verify(mockConfigValidator).validateConfig(mockCommandConfig, TEST_NODE_ID, mockJobContext);
  }

  @Test
  void testExecuteWithSuccessfulFetch() throws Exception {
    List<SerializedEvent> fetched = List.of(new SerializedEvent(null, JSON, null));
    when(mockFetcher.fetch())
        .thenAnswer(
            i -> {
              command.terminate();
              return fetched;
            });

    // Setup commit strategy
    when(mockCommitStrategy.getCommitMode()).thenReturn(CommitStrategy.CommitMode.BATCH);
    when(mockCommitStrategy.shouldCommitNow(anyInt(), anyLong())).thenReturn(false);

    // Execute
    command.initialize(mockMetricClientProvider);
    command.execute("testUser", mockSourceEventAcceptor);

    verify(mockSourceEventAcceptor).accept(Collections.singletonList(RECORD));
    verify(mockCommitter).commitThrough(1);
    verify(mockSourceEventAcceptor).terminate();
    verify(dataSizeCounter).increase(JSON.length, Map.of());
    verify(inputEventCounter).increase(1, Map.of());
    verify(deserializeFailureCounter, never()).increase(anyLong(), anyMap());
    verify(deserializeFailureCounter, never()).increase(anyMap());
  }

  @Test
  void testExecuteWithProcessingError() throws Exception {
    SerializedEvent serializedEvent = new SerializedEvent(null, JSON, null);
    List<SerializedEvent> fetched = List.of(serializedEvent);

    // Setup processing error
    RuntimeException testException = new RuntimeException("Test processing error");
    doThrow(testException).when(mockSourceEventAcceptor).accept(any());

    when(mockFetcher.fetch())
        .thenAnswer(
            invocation -> {
              command.terminate();
              return fetched;
            });

    when(mockEncoder.serialize(same(serializedEvent))).thenReturn(serializedEvent);

    // Setup commit strategy
    when(mockCommitStrategy.getCommitMode()).thenReturn(CommitStrategy.CommitMode.BATCH);
    when(mockCommitStrategy.shouldCommitNow(anyInt(), anyLong())).thenReturn(false);

    // Execute
    command.initialize(mockMetricClientProvider);
    command.execute("testUser", mockSourceEventAcceptor);

    verify(mockEncoder).serialize(same(serializedEvent));
    // Verify DLQ writing
    verify(mockDlqWriter)
        .writeToDlq(
            anyLong(), same(serializedEvent), contains("Test processing error"), eq("unknown"));
    verify(dataSizeCounter).increase(JSON.length, Map.of());
    verify(inputEventCounter).increase(1, Map.of());
    verify(deserializeFailureCounter, never()).increase(anyLong(), anyMap());
    verify(deserializeFailureCounter, never()).increase(anyMap());
  }

  @Test
  public void testExecuteWithDeserError() throws Exception {
    SerializedEvent serializedEvent = new SerializedEvent(null, NOT_JSON, null);
    when(mockFetcher.fetch())
        .thenAnswer(
            invocation -> {
              command.terminate();
              return List.of(serializedEvent);
            });
    when(mockEncoder.serialize(same(serializedEvent))).thenReturn(serializedEvent);

    // Setup commit strategy
    when(mockCommitStrategy.getCommitMode()).thenReturn(CommitStrategy.CommitMode.BATCH);
    when(mockCommitStrategy.shouldCommitNow(anyInt(), anyLong())).thenReturn(false);

    command.initialize(mockMetricClientProvider);
    command.execute("testUser", mockSourceEventAcceptor);

    verify(mockEncoder).serialize(same(serializedEvent));
    verify(mockDlqWriter)
        .writeToDlq(anyLong(), same(serializedEvent), contains("MALFORMED"), eq(TEST_NODE_ID));
    verify(dataSizeCounter).increase(NOT_JSON.length, Map.of());
    verify(inputEventCounter, never()).increase(anyLong(), anyMap());
    verify(inputEventCounter, never()).increase(anyMap());
    verify(deserializeFailureCounter).increase(Map.of());
  }

  @Test
  void testExecuteWithDownstreamNodeError() throws Exception {
    SerializedEvent serializedEvent = new SerializedEvent(null, JSON, null);
    List<SerializedEvent> fetched = List.of(serializedEvent);

    NodeExecutionException downstreamError =
        new NodeExecutionException(
            "parseNode", "parser", "Parse failed", new RuntimeException("Parse failed"));
    doThrow(downstreamError).when(mockSourceEventAcceptor).accept(any());

    when(mockFetcher.fetch())
        .thenAnswer(
            invocation -> {
              command.terminate();
              return fetched;
            });

    when(mockEncoder.serialize(same(serializedEvent))).thenReturn(serializedEvent);

    when(mockCommitStrategy.getCommitMode()).thenReturn(CommitStrategy.CommitMode.BATCH);
    when(mockCommitStrategy.shouldCommitNow(anyInt(), anyLong())).thenReturn(false);

    command.initialize(mockMetricClientProvider);
    command.execute("testUser", mockSourceEventAcceptor);

    verify(mockDlqWriter)
        .writeToDlq(anyLong(), same(serializedEvent), contains("Parse failed"), eq("parseNode"));
  }

  @Test
  void testCommandName() {
    assertEquals(TEST_COMMAND_NAME, command.commandName());
  }

  @Test
  void aFailedSourceFailsTheRunAfterClosingTheSinks() throws Exception {
    when(mockFetcher.fetch()).thenThrow(new SourceFailedException("position refused"));

    command.initialize(mockMetricClientProvider);
    SourceFailedException failure =
        assertThrows(
            SourceFailedException.class,
            () -> command.execute("testUser", mockSourceEventAcceptor));

    assertEquals("position refused", failure.getMessage());
    verify(mockSourceEventAcceptor).terminate();
    verify(mockCommitter, never()).commitThrough(anyInt());
  }

  @Test
  void aSourceThatFailsWhileStoppingDoesNotFailTheRun() throws Exception {
    when(mockFetcher.fetch())
        .thenAnswer(
            call -> {
              command.requestStop();
              throw new SourceFailedException("position refused");
            });

    command.initialize(mockMetricClientProvider);
    command.execute("testUser", mockSourceEventAcceptor);

    verify(mockSourceEventAcceptor).terminate();
  }

  @Test
  void anyOtherFetchFailureFailsTheRunAfterClosingTheSinks() throws Exception {
    when(mockFetcher.fetch()).thenThrow(new IllegalStateException("the connection failed"));

    command.initialize(mockMetricClientProvider);
    IllegalStateException failure =
        assertThrows(
            IllegalStateException.class,
            () -> command.execute("testUser", mockSourceEventAcceptor));

    assertEquals("the connection failed", failure.getMessage());
    verify(mockSourceEventAcceptor).terminate();
    verify(mockCommitter, never()).commitThrough(anyInt());
  }

  @Test
  void anyOtherFetchFailureWhileStoppingDoesNotFailTheRun() throws Exception {
    when(mockFetcher.fetch())
        .thenAnswer(
            call -> {
              command.requestStop();
              throw new IllegalStateException("the client is closed");
            });

    command.initialize(mockMetricClientProvider);
    command.execute("testUser", mockSourceEventAcceptor);

    verify(mockSourceEventAcceptor).terminate();
  }

  @Test
  void testFetcherExhaustedStopsLoop() throws Exception {
    // Setup fetcher to signal exhausted after first fetch
    when(mockFetcher.fetch()).thenReturn(List.of());
    when(mockFetcher.isExhausted()).thenReturn(true);

    // Setup commit strategy
    when(mockCommitStrategy.getCommitMode()).thenReturn(CommitStrategy.CommitMode.BATCH);
    when(mockCommitStrategy.shouldCommitNow(anyInt(), anyLong())).thenReturn(false);

    // Execute
    command.initialize(mockMetricClientProvider);
    command.execute("testUser", mockSourceEventAcceptor);

    // Verify only one fetch due to isExhausted()
    verify(mockFetcher, times(1)).fetch();
    verify(mockSourceEventAcceptor).terminate();
    verify(dataSizeCounter, never()).increase(anyLong(), anyMap());
    verify(dataSizeCounter, never()).increase(anyMap());
    verify(inputEventCounter, never()).increase(anyLong(), anyMap());
    verify(inputEventCounter, never()).increase(anyMap());
    verify(deserializeFailureCounter, never()).increase(anyLong(), anyMap());
    verify(deserializeFailureCounter, never()).increase(anyMap());
  }

  @Test
  void testFetcherExhaustedWithDataProcessesBeforeExit() throws Exception {
    List<SerializedEvent> fetched = List.of(new SerializedEvent(null, JSON, null));

    when(mockFetcher.fetch()).thenReturn(fetched);
    when(mockFetcher.isExhausted()).thenReturn(true);

    // Setup commit strategy
    when(mockCommitStrategy.getCommitMode()).thenReturn(CommitStrategy.CommitMode.BATCH);
    when(mockCommitStrategy.shouldCommitNow(anyInt(), anyLong())).thenReturn(false);

    // Execute
    command.initialize(mockMetricClientProvider);
    command.execute("testUser", mockSourceEventAcceptor);

    // Verify data was processed before exit
    verify(mockFetcher, times(1)).fetch();
    verify(mockSourceEventAcceptor).accept(Collections.singletonList(RECORD));
    verify(mockCommitter).commitThrough(1);
    verify(mockSourceEventAcceptor).terminate();
  }

  @Test
  void testNoDlqConfigReturnsNoOpSampler() throws Exception {
    // No DLQ config set — sampler should be no-op and not cause issues
    when(mockJobContext.getDlqConfig()).thenReturn(null);

    SerializedEvent raw = new SerializedEvent(null, JSON, null);
    when(mockFetcher.fetch())
        .thenAnswer(
            i -> {
              command.terminate();
              return List.of(raw);
            });
    when(mockCommitStrategy.getCommitMode()).thenReturn(CommitStrategy.CommitMode.BATCH);
    when(mockCommitStrategy.shouldCommitNow(anyInt(), anyLong())).thenReturn(false);

    command.initialize(mockMetricClientProvider);
    command.execute("testUser", mockSourceEventAcceptor);

    verify(mockSourceEventAcceptor).accept(Collections.singletonList(RECORD));
    verify(mockSourceEventAcceptor).terminate();
  }

  @Test
  void plainConverterSamplesTheFetchedMessages() throws Exception {
    when(mockJobContext.getDlqConfig()).thenReturn(JobContext.S3DlqConfig.builder().build());
    List<SerializedEvent> samples = new ArrayList<>();
    command.sampleWriter = mock(DlqWriter.class);
    doAnswer(
            invocation -> {
              samples.add(invocation.getArgument(1));
              return null;
            })
        .when(command.sampleWriter)
        .writeToDlq(anyLong(), any(), anyString(), anyString());
    when(mockEncoder.serialize(any()))
        .thenAnswer(
            invocation -> {
              SerializedEvent raw = invocation.getArgument(0);
              return new SerializedEvent(
                  null,
                  ("encoded " + new String(raw.value(), StandardCharsets.UTF_8)).getBytes(),
                  null);
            });
    List<SerializedEvent> fetched =
        IntStream.range(0, 15)
            .mapToObj(i -> new SerializedEvent(null, ("{\"a\":" + i + "}").getBytes(), null))
            .toList();
    when(mockFetcher.fetch())
        .thenAnswer(
            i -> {
              command.terminate();
              return fetched;
            });
    when(mockCommitStrategy.getCommitMode()).thenReturn(CommitStrategy.CommitMode.BATCH);
    when(mockCommitStrategy.shouldCommitNow(anyInt(), anyLong())).thenReturn(false);

    command.initialize(mockMetricClientProvider);
    command.execute("testUser", mockSourceEventAcceptor);

    Set<String> sampled = new HashSet<>();
    samples.forEach(sample -> sampled.add(new String(sample.value(), StandardCharsets.UTF_8)));
    Set<String> encoded = new HashSet<>();
    IntStream.range(0, 15).forEach(i -> encoded.add("encoded {\"a\":" + i + "}"));
    assertEquals(10, samples.size());
    assertEquals(10, sampled.size());
    assertTrue(encoded.containsAll(sampled), sampled.toString());
  }

  @Test
  void theSinksAreClosedBeforeTheLastSamplesAreUploaded() throws Exception {
    givenADlq(Map.of());
    command.sampleWriter = mock(DlqWriter.class);
    when(mockFetcher.isExhausted()).thenReturn(true);

    command.initialize(mockMetricClientProvider);
    command.execute("testUser", mockSourceEventAcceptor);

    InOrder order = inOrder(mockSourceEventAcceptor, command.sampleWriter);
    order.verify(mockSourceEventAcceptor).terminate();
    order.verify(command.sampleWriter).close();
  }

  @Test
  void aJobThatSkipsRawDataSamplingGetsTheNoOpSampler() {
    givenADlq(Map.of(JobContext.FLAG_SKIP_RAW_DATA_SAMPLING, true));
    try (MockedStatic<DlqWriterFactory> factory = mockStatic(DlqWriterFactory.class)) {
      RawDataSampler<SerializedEvent> sampler = command.createRawDataSampler(mockEncoder);

      assertSame(RawDataSampler.noOp(), sampler);
      factory.verify(() -> DlqWriterFactory.createSampleWriter(any(), any()), never());
    }
  }

  static List<Map<String, Serializable>> propertiesOfAJobThatSamples() {
    return List.of(Map.of(), Map.of(JobContext.FLAG_SKIP_RAW_DATA_SAMPLING, false));
  }

  @ParameterizedTest
  @MethodSource("propertiesOfAJobThatSamples")
  void aJobWithADlqSamplesRawData(Map<String, Serializable> otherProperties) {
    JobContext.DlqConfig dlqConfig = givenADlq(otherProperties);
    try (MockedStatic<DlqWriterFactory> factory = mockStatic(DlqWriterFactory.class)) {
      factory
          .when(() -> DlqWriterFactory.createSampleWriter(dlqConfig, SAMPLE_KEY_PREFIX))
          .thenReturn(mockDlqWriter);

      RawDataSampler<SerializedEvent> sampler = command.createRawDataSampler(mockEncoder);

      assertNotSame(RawDataSampler.noOp(), sampler);
      factory.verify(
          () -> DlqWriterFactory.createSampleWriter(dlqConfig, SAMPLE_KEY_PREFIX), times(1));
    }
  }

  private JobContext.DlqConfig givenADlq(Map<String, Serializable> otherProperties) {
    JobContext.DlqConfig dlqConfig =
        JobContext.S3DlqConfig.builder().region("us-east-1").bucket("dlq-bucket").build();
    Map<String, Serializable> properties = new HashMap<>(otherProperties);
    properties.put(JobContext.DATA_KEY_PREFIX, SAMPLE_KEY_PREFIX);
    when(mockJobContext.getDlqConfig()).thenReturn(dlqConfig);
    when(mockJobContext.getOtherProperties()).thenReturn(properties);
    return dlqConfig;
  }
}
