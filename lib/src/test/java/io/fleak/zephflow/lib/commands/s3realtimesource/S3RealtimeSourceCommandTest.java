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
package io.fleak.zephflow.lib.commands.s3realtimesource;

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_NAME_INPUT_DESER_ERR_COUNT;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.SourceCommand.SourceType;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.commands.JsonConfigParser;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.commands.source.BatchEmittingConverter;
import io.fleak.zephflow.lib.commands.source.SimpleSourceCommand;
import io.fleak.zephflow.lib.commands.source.SourceExecutionContext;
import io.fleak.zephflow.lib.credentials.AwsCredential;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.dlq.DlqWriterFactory;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;

/** Exercises the full factory -> parse -> validate -> createExecutionContext wiring. */
class S3RealtimeSourceCommandTest {

  @Test
  void buildsStreamingExecutionContext() throws Exception {
    JobContext jobContext = TestUtils.buildJobContext(new HashMap<>());
    S3RealtimeSourceCommand command =
        new S3RealtimeSourceCommandFactory().createCommand("node", jobContext);

    Map<String, Object> config =
        Map.of(
            "queueUrl", "https://sqs.us-east-1.amazonaws.com/123456789012/q",
            "regionStr", "us-east-1",
            "decoding", Decodings.autoCompressionConfig(Decodings.JSON_LINES));
    command.parseAndValidateArg(config);
    command.initialize(mock(MetricClientProvider.class));
    INITIALIZED.add(command);

    assertEquals(SourceType.STREAMING, command.sourceType());
    assertEquals("s3rtsource", command.commandName());
    assertInstanceOf(SourceExecutionContext.class, command.getExecutionContext());

    command.terminate();
  }

  @ParameterizedTest
  @ValueSource(strings = {"shared", "override", "default"})
  void realCommandUsesRecordRegionsAndPreservesCredentialsAndEndpoint(String mode)
      throws Exception {
    JobContext job = TestUtils.buildJobContext(new HashMap<>());
    Map<String, Object> config = config();
    AwsCredential queueCredential = null;
    AwsCredential objectCredential = null;
    if (!mode.equals("default")) {
      config.put("credentialId", "queue-credential");
      job.getOtherProperties()
          .put(
              "queue-credential",
              new HashMap<>(Map.of("username", "queue-key", "password", "queue-secret")));
      queueCredential = new AwsCredential.AccessKey("queue-key", "queue-secret");
      objectCredential = queueCredential;
    }
    if (mode.equals("override")) {
      config.put("s3CredentialId", "s3-credential");
      job.getOtherProperties()
          .put(
              "s3-credential",
              new HashMap<>(Map.of("username", "s3-key", "password", "s3-secret")));
      objectCredential = new AwsCredential.AccessKey("s3-key", "s3-secret");
    }
    config.put("s3RegionStr", "ap-south-1");
    config.put("s3EndpointOverride", "http://localhost:4566");
    AwsClientFactory factory = mock(AwsClientFactory.class);
    AwsCredentialsSource queueCredentials = credentialsSource();
    AwsCredentialsSource objectCredentials =
        mode.equals("override") ? credentialsSource() : queueCredentials;
    when(factory.credentialsSource(queueCredential)).thenReturn(queueCredentials);
    if (mode.equals("override")) {
      when(factory.credentialsSource(objectCredential)).thenReturn(objectCredentials);
    }
    SqsClient sqs = mock(SqsClient.class);
    S3Client europe = mock(S3Client.class);
    S3Client west = mock(S3Client.class);
    when(factory.sqsClient("us-east-1", queueCredentials)).thenReturn(sqs);
    when(factory.s3Client("eu-central-1", objectCredentials, "http://localhost:4566"))
        .thenReturn(europe);
    when(factory.s3Client("us-west-2", objectCredentials, "http://localhost:4566"))
        .thenReturn(west);
    when(europe.getObject(any(GetObjectRequest.class)))
        .thenAnswer(invocation -> stream("{\"region\":\"europe\"}"));
    when(west.getObject(any(GetObjectRequest.class)))
        .thenAnswer(invocation -> stream("{\"region\":\"west\"}"));

    S3RealtimeSourceCommand command = initialize(job, config, factory);
    verify(factory).credentialsSource(queueCredential);
    if (mode.equals("override")) {
      verify(factory).credentialsSource(objectCredential);
    }
    verify(factory).sqsClient("us-east-1", queueCredentials);
    verify(factory, never()).s3Client(any(), any(AwsCredentialsSource.class), any());
    SourceExecutionContext<S3EventMessage> context = context(command);
    S3EventMessage first =
        message(
            "first",
            List.of(
                new S3ObjectRef("b", "one", "eu-central-1"),
                new S3ObjectRef("b", "two", "us-west-2")));
    S3EventMessage second =
        message("second", List.of(new S3ObjectRef("b", "three", "eu-central-1")));
    assertEquals(2, emitted(context, first).size());
    assertEquals(1, emitted(context, second).size());
    verify(factory).s3Client("eu-central-1", objectCredentials, "http://localhost:4566");
    verify(factory).s3Client("us-west-2", objectCredentials, "http://localhost:4566");
    verifyNoMoreInteractions(factory);
    verify(europe, times(2)).getObject(any(GetObjectRequest.class));
    verify(west).getObject(any(GetObjectRequest.class));
    context.fetcher().committer().commit();
    verify(sqs)
        .deleteMessage(
            DeleteMessageRequest.builder()
                .queueUrl((String) config.get("queueUrl"))
                .receiptHandle("first")
                .build());
    verify(sqs)
        .deleteMessage(
            DeleteMessageRequest.builder()
                .queueUrl((String) config.get("queueUrl"))
                .receiptHandle("second")
                .build());
    verify(queueCredentials, never()).close();
    verify(objectCredentials, never()).close();
    command.terminate();
    verify(sqs).close();
    verify(europe).close();
    verify(west).close();
    verify(queueCredentials, atLeastOnce()).close();
    verify(objectCredentials, atLeastOnce()).close();
  }

  /** A source that hands itself to whatever is built to own it, as the real one does. */
  private static AwsCredentialsSource credentialsSource() {
    AwsCredentialsSource source = mock(AwsCredentialsSource.class);
    when(source.ownedBy(any()))
        .thenAnswer(
            invocation ->
                invocation.<Function<AwsCredentialsSource, Object>>getArgument(0).apply(source));
    return source;
  }

  @Test
  void notS3MessageCountsAsDeserializeFailureOnThePanelCounter() throws Exception {
    AwsClientFactory factory = mock(AwsClientFactory.class);
    SqsClient sqs = mock(SqsClient.class);
    when(factory.credentialsSource(any())).thenReturn(AwsCredentialsSource.processIdentity());
    when(factory.sqsClient(any(), any(AwsCredentialsSource.class))).thenReturn(sqs);
    when(sqs.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(
            ReceiveMessageResponse.builder()
                .messages(
                    Message.builder()
                        .messageId("m")
                        .receiptHandle("r")
                        .body("{\"event_id\":1}")
                        .build())
                .build());
    FleakCounter deserFailures = mock(FleakCounter.class);
    FleakCounter other = mock(FleakCounter.class);
    MetricClientProvider metrics = mock(MetricClientProvider.class);
    when(metrics.counter(anyString(), anyMap())).thenReturn(other);
    when(metrics.counter(eq(METRIC_NAME_INPUT_DESER_ERR_COUNT), anyMap()))
        .thenReturn(deserFailures);
    S3RealtimeSourceCommand command =
        new S3RealtimeSourceCommand(
            "node",
            TestUtils.buildJobContext(new HashMap<>()),
            new JsonConfigParser<>(S3RealtimeSourceDto.Config.class),
            new S3RealtimeSourceConfigValidator(),
            factory);
    command.parseAndValidateArg(config());
    command.initialize(metrics);
    INITIALIZED.add(command);

    assertTrue(context(command).fetcher().fetch().isEmpty());

    verify(deserFailures).increase(Map.of());
    verifyNoInteractions(other);
    verify(sqs, never()).deleteMessage(any(DeleteMessageRequest.class));
  }

  @Test
  void successfulContextCleanupClosesDlqAndDirectTerminatePropagatesCleanupFailure()
      throws Exception {
    JobContext job = TestUtils.buildJobContext(new HashMap<>());
    job.setDlqConfig(JobContext.S3DlqConfig.builder().build());
    DlqWriter dlq = mock(DlqWriter.class);
    AwsClientFactory factory = mock(AwsClientFactory.class);
    SqsClient sqs = mock(SqsClient.class);
    when(factory.credentialsSource(any())).thenReturn(AwsCredentialsSource.processIdentity());
    when(factory.sqsClient(any(), any(AwsCredentialsSource.class))).thenReturn(sqs);
    S3RealtimeSourceCommand command;
    try (var dlqFactory = mockStatic(DlqWriterFactory.class)) {
      dlqFactory
          .when(
              () ->
                  DlqWriterFactory.createDlqWriter(eq(job.getDlqConfig()), isNull(), any(), any()))
          .thenReturn(dlq);
      command = initialize(job, config(), factory);
    }
    verify(dlq).open();
    RuntimeException cause = new IllegalStateException("sqs close");
    doThrow(cause).doNothing().when(sqs).close();
    RuntimeException failure = assertThrows(RuntimeException.class, command::terminate);
    assertSame(cause, failure.getCause());
    assertTrue(command.isInitialized());
    command.terminate();
    assertFalse(command.isInitialized());
    verify(sqs, times(2)).close();
    verify(dlq).close();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void executeLogsCompleteCleanupFailureAndFollowingTerminateRetries(boolean transientFailure)
      throws Exception {
    AwsClientFactory factory = mock(AwsClientFactory.class);
    SqsClient sqs = mock(SqsClient.class);
    S3Client europe = mock(S3Client.class);
    S3Client west = mock(S3Client.class);
    when(factory.credentialsSource(any())).thenReturn(AwsCredentialsSource.processIdentity());
    when(factory.sqsClient(any(), any(AwsCredentialsSource.class))).thenReturn(sqs);
    when(factory.s3Client(eq("eu-central-1"), any(AwsCredentialsSource.class), any()))
        .thenReturn(europe);
    when(factory.s3Client(eq("us-west-2"), any(AwsCredentialsSource.class), any()))
        .thenReturn(west);
    when(europe.getObject(any(GetObjectRequest.class)))
        .thenAnswer(invocation -> stream("{\"ok\":1}"));
    when(west.getObject(any(GetObjectRequest.class)))
        .thenAnswer(invocation -> stream("{\"ok\":2}"));
    RuntimeException firstCause = new IllegalStateException("first close failure");
    RuntimeException secondCause = new IllegalStateException("second close failure");
    if (transientFailure) {
      doThrow(firstCause).doNothing().when(europe).close();
      doThrow(secondCause).doNothing().when(west).close();
    } else {
      doThrow(firstCause).when(europe).close();
      doThrow(secondCause).when(west).close();
    }
    String notification =
        """
        {"Records":[
          {"eventName":"ObjectCreated:Put","awsRegion":"eu-central-1","s3":{"bucket":{"name":"b"},"object":{"key":"one"}}},
          {"eventName":"ObjectCreated:Put","awsRegion":"us-west-2","s3":{"bucket":{"name":"b"},"object":{"key":"two"}}}
        ]}
        """;
    when(sqs.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(
            ReceiveMessageResponse.builder()
                .messages(
                    Message.builder().messageId("m").receiptHandle("r").body(notification).build())
                .build())
        .thenThrow(new IllegalStateException("stop test source"));
    S3RealtimeSourceCommand command =
        initialize(TestUtils.buildJobContext(new HashMap<>()), config(), factory);
    List<LogEvent> logs = new ArrayList<>();
    Logger logger = (Logger) LogManager.getLogger(SimpleSourceCommand.class);
    AbstractAppender appender =
        new AbstractAppender(
            "cleanup-test",
            null,
            PatternLayout.createDefaultLayout(),
            false,
            Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            logs.add(event.toImmutable());
          }
        };
    appender.start();
    logger.addAppender(appender);
    try {
      SourceEventAcceptor acceptor = mock(SourceEventAcceptor.class);
      command.execute("test", acceptor);
      ArgumentCaptor<List<RecordFleakData>> batches = ArgumentCaptor.captor();
      verify(acceptor, times(2)).accept(batches.capture());
      assertEquals(
          List.of(
              List.of(FleakData.wrap(Map.of("ok", 1))), List.of(FleakData.wrap(Map.of("ok", 2)))),
          batches.getAllValues());
      List<LogEvent> cleanupLogs =
          logs.stream()
              .filter(
                  event ->
                      event
                          .getMessage()
                          .getFormattedMessage()
                          .equals("failed to terminate source command"))
              .toList();
      assertEquals(1, cleanupLogs.size());
      LogEvent event = cleanupLogs.getFirst();
      assertEquals(Level.ERROR, event.getLevel());
      assertNotNull(event.getThrown());
      assertTrue(event.getThrown().getMessage().contains("node"));
      Throwable regionalFailure = event.getThrown().getCause();
      assertTrue(regionalFailure.getMessage().contains("eu-central-1"));
      assertSame(firstCause, regionalFailure.getCause());
      assertEquals(1, regionalFailure.getSuppressed().length);
      assertTrue(regionalFailure.getSuppressed()[0].getMessage().contains("us-west-2"));
      assertSame(secondCause, regionalFailure.getSuppressed()[0].getCause());
      assertTrue(command.isInitialized());
      if (transientFailure) {
        assertDoesNotThrow(command::terminate);
        assertFalse(command.isInitialized());
      } else {
        RuntimeException repeatedFailure = assertThrows(RuntimeException.class, command::terminate);
        assertSame(firstCause, repeatedFailure.getCause().getCause());
        assertSame(secondCause, repeatedFailure.getCause().getSuppressed()[0].getCause());
        assertTrue(command.isInitialized());
      }
      verify(sqs, times(2)).close();
      verify(europe, times(2)).close();
      verify(west, times(2)).close();
    } finally {
      logger.removeAppender(appender);
      appender.stop();
    }
  }

  @Test
  void retainsLegacyRegionDtoJsonAndPublicMethodsWithoutAcceptingUnknownFields() {
    JsonConfigParser<S3RealtimeSourceDto.Config> parser =
        new JsonConfigParser<>(S3RealtimeSourceDto.Config.class);
    Map<String, Object> input = config();
    input.put("s3RegionStr", "ap-south-1");
    S3RealtimeSourceDto.Config parsed = parser.parseConfig(input);
    assertEquals("ap-south-1", parsed.getS3RegionStr());
    S3RealtimeSourceDto.Config built =
        S3RealtimeSourceDto.Config.builder()
            .queueUrl("queue")
            .regionStr("us-east-1")
            .decoding(Decodings.autoCompression(Decodings.JSON_LINES))
            .s3RegionStr("us-west-2")
            .build();
    assertEquals("us-west-2", built.getS3RegionStr());
    built.setS3RegionStr("eu-central-1");
    assertEquals("eu-central-1", OBJECT_MAPPER.convertValue(built, Map.class).get("s3RegionStr"));
    input.put("unknownS3Region", "eu-west-1");
    assertThrows(IllegalArgumentException.class, () -> parser.parseConfig(input));
  }

  @ParameterizedTest
  @ValueSource(strings = {"download", "decode", "factory"})
  void closesCreatedClientsAfterObjectFailureAndKeepsGoodSibling(String failureMode)
      throws Exception {
    AwsClientFactory factory = mock(AwsClientFactory.class);
    SqsClient sqs = mock(SqsClient.class);
    S3Client europe = mock(S3Client.class);
    S3Client west = mock(S3Client.class);
    when(factory.credentialsSource(any())).thenReturn(AwsCredentialsSource.processIdentity());
    when(factory.sqsClient(any(), any(AwsCredentialsSource.class))).thenReturn(sqs);
    when(factory.s3Client(eq("eu-central-1"), any(AwsCredentialsSource.class), any()))
        .thenReturn(europe);
    when(europe.getObject(any(GetObjectRequest.class)))
        .thenAnswer(invocation -> stream("{\"ok\":1}"));
    if (failureMode.equals("factory")) {
      when(factory.s3Client(eq("us-west-2"), any(AwsCredentialsSource.class), any()))
          .thenThrow(new IllegalStateException("factory failed"));
    } else {
      when(factory.s3Client(eq("us-west-2"), any(AwsCredentialsSource.class), any()))
          .thenReturn(west);
      if (failureMode.equals("download")) {
        when(west.getObject(any(GetObjectRequest.class)))
            .thenThrow(new IllegalStateException("download failed"));
      } else {
        when(west.getObject(any(GetObjectRequest.class)))
            .thenAnswer(invocation -> stream("invalid JSON"));
      }
    }
    S3RealtimeSourceCommand command =
        initialize(TestUtils.buildJobContext(new HashMap<>()), config(), factory);
    SourceExecutionContext<S3EventMessage> context = context(command);
    S3EventMessage message =
        message(
            "receipt",
            List.of(
                new S3ObjectRef("b", "one", "eu-central-1"),
                new S3ObjectRef("b", "two", "us-west-2")));
    assertEquals(1, emitted(context, message).size());
    command.terminate();
    verify(sqs).close();
    verify(europe).close();
    if (failureMode.equals("factory")) {
      verifyNoInteractions(west);
    } else {
      verify(west).close();
    }
  }

  @Test
  void theSpoolDirectoryIsCreatedOnInitializeAndDeletedOnTerminate() throws Exception {
    AwsClientFactory factory = mock(AwsClientFactory.class);
    when(factory.credentialsSource(any())).thenReturn(AwsCredentialsSource.processIdentity());
    when(factory.sqsClient(any(), any(AwsCredentialsSource.class)))
        .thenReturn(mock(SqsClient.class));

    S3RealtimeSourceCommand command =
        initialize(TestUtils.buildJobContext(new HashMap<>()), config(), factory);
    Path spool = command.getSpoolDirectory().getPath();
    assertEquals(Path.of(System.getProperty("user.dir")), spool.getParent());
    assertTrue(Files.isDirectory(spool));

    command.terminate();
    command.terminate();
    assertFalse(Files.exists(spool));
  }

  private static Map<String, Object> config() {
    return new HashMap<>(
        Map.of(
            "queueUrl",
            "https://sqs.us-east-1.amazonaws.com/123456789012/q",
            "regionStr",
            "us-east-1",
            "decoding",
            Decodings.autoCompressionConfig(Decodings.JSON_LINES)));
  }

  /** Terminates what a test initialized, also when it fails, so no spool directory is left. */
  @AfterEach
  void terminateInitializedCommands() {
    for (S3RealtimeSourceCommand command : INITIALIZED) {
      try {
        command.terminate();
      } catch (Exception e) {
        // the test already asserted what it needed about termination
      }
    }
    INITIALIZED.clear();
  }

  private static final List<S3RealtimeSourceCommand> INITIALIZED = new ArrayList<>();

  private static S3RealtimeSourceCommand initialize(
      JobContext job, Map<String, Object> config, AwsClientFactory factory) throws Exception {
    S3RealtimeSourceCommand command =
        new S3RealtimeSourceCommand(
            "node",
            job,
            new JsonConfigParser<>(S3RealtimeSourceDto.Config.class),
            new S3RealtimeSourceConfigValidator(),
            factory);
    command.parseAndValidateArg(config);
    MetricClientProvider metrics = mock(MetricClientProvider.class);
    when(metrics.counter(anyString(), anyMap())).thenReturn(mock(FleakCounter.class));
    command.initialize(metrics);
    INITIALIZED.add(command);
    return command;
  }

  @SuppressWarnings("unchecked")
  private static SourceExecutionContext<S3EventMessage> context(S3RealtimeSourceCommand command) {
    return (SourceExecutionContext<S3EventMessage>) command.getExecutionContext();
  }

  /**
   * The records the converter emits for one message, which is then acknowledged as
   * SimpleSourceCommand does once a message is done.
   */
  private static List<RecordFleakData> emitted(
      SourceExecutionContext<S3EventMessage> context, S3EventMessage message) {
    List<RecordFleakData> records = new ArrayList<>();
    BatchEmittingConverter<S3EventMessage> converter =
        (BatchEmittingConverter<S3EventMessage>) context.converter();
    converter.emit(
        message,
        context,
        new BatchEmittingConverter.Emitter() {
          @Override
          public void accept(List<RecordFleakData> batch) {
            records.addAll(batch);
          }

          @Override
          public boolean stopped() {
            return false;
          }
        });
    converter.acknowledge(message);
    return records;
  }

  private static S3EventMessage message(String receipt, List<S3ObjectRef> refs) {
    return new S3EventMessage("m-" + receipt, receipt, "raw-body", refs);
  }

  private static ResponseInputStream<GetObjectResponse> stream(String body) {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    return new ResponseInputStream<>(
        GetObjectResponse.builder().contentLength((long) bytes.length).build(),
        new ByteArrayInputStream(bytes));
  }
}
