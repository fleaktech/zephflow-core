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
package io.fleak.zephflow.lib.commands;

import static io.fleak.zephflow.lib.TestUtils.causeChainMessages;
import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.aws.AwsRoleException;
import io.fleak.zephflow.lib.aws.RoleTestSupport;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.commands.kinesis.KinesisSinkCommand;
import io.fleak.zephflow.lib.commands.kinesis.KinesisSinkConfigValidator;
import io.fleak.zephflow.lib.commands.kinesis.KinesisSinkDto;
import io.fleak.zephflow.lib.commands.kinesissource.KinesisSourceCommand;
import io.fleak.zephflow.lib.commands.kinesissource.KinesisSourceConfigValidator;
import io.fleak.zephflow.lib.commands.kinesissource.KinesisSourceDto;
import io.fleak.zephflow.lib.commands.s3.S3SinkCommand;
import io.fleak.zephflow.lib.commands.s3.S3SinkConfigValidator;
import io.fleak.zephflow.lib.commands.s3.S3SinkDto;
import io.fleak.zephflow.lib.commands.s3realtimesource.S3RealtimeSourceCommand;
import io.fleak.zephflow.lib.commands.s3realtimesource.S3RealtimeSourceConfigValidator;
import io.fleak.zephflow.lib.commands.s3realtimesource.S3RealtimeSourceDto;
import io.fleak.zephflow.lib.commands.sqssink.SqsSinkCommand;
import io.fleak.zephflow.lib.commands.sqssink.SqsSinkConfigValidator;
import io.fleak.zephflow.lib.commands.sqssink.SqsSinkDto;
import io.fleak.zephflow.lib.commands.sqssource.SqsSourceCommand;
import io.fleak.zephflow.lib.commands.sqssource.SqsSourceConfigValidator;
import io.fleak.zephflow.lib.commands.sqssource.SqsSourceDto;
import io.fleak.zephflow.lib.credentials.AwsCredential;
import io.fleak.zephflow.lib.utils.MiscUtils;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.stream.Stream;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** How each AWS node that takes its clients from the factory picks what it signs with. */
class AwsNodeCredentialTest {
  private static final String CREDENTIAL_ID = "aws_credential";
  private static final String ROLE_ARN = "arn:aws:iam::123456789012:role/reader";
  private static final Map<String, Object> ROLE_ENTRY =
      Map.of(
          "roleArn", ROLE_ARN, "externalId", "organization-external-id", "enforceExternalId", true);
  private static final AwsCredential ROLE =
      new AwsCredential.Role(ROLE_ARN, "organization-external-id", "zephflow", true);
  private static final Map<String, Object> ACCESS_KEY_ENTRY =
      Map.of("username", "access-key-id", "password", "secret-access-key");
  private static final AwsCredential ACCESS_KEY =
      new AwsCredential.AccessKey("access-key-id", "secret-access-key");
  private static final Map<String, Object> JSON_LINES_ENCODING =
      Map.of("format", Map.of("type", "json", "mode", "lines"));
  private static final Map<String, Object> NO_ENTRY = Map.of();
  private static final String QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/123456789012/q";

  record Node(
      String name,
      Class<?> configClass,
      BiFunction<JobContext, AwsClientFactory, OperatorCommand> command,
      Map<String, Object> config) {
    @Override
    public String toString() {
      return name;
    }
  }

  static Stream<Node> nodes() {
    return Stream.of(
        new Node(
            "S3 sink",
            S3SinkDto.Config.class,
            (jobContext, factory) ->
                new S3SinkCommand(
                    "node",
                    jobContext,
                    new JsonConfigParser<>(S3SinkDto.Config.class),
                    new S3SinkConfigValidator(),
                    factory),
            Map.of(
                "regionStr",
                "us-east-1",
                "bucketName",
                "bucket",
                "keyName",
                "key",
                "batchSize",
                10,
                "flushIntervalMillis",
                1000,
                "encoding",
                JSON_LINES_ENCODING)),
        new Node(
            "SQS sink",
            SqsSinkDto.Config.class,
            (jobContext, factory) ->
                new SqsSinkCommand(
                    "node",
                    jobContext,
                    new JsonConfigParser<>(SqsSinkDto.Config.class),
                    new SqsSinkConfigValidator(),
                    factory),
            Map.of(
                "regionStr",
                "us-east-1",
                "queueUrl",
                QUEUE_URL,
                "encoding",
                Map.of("format", Map.of("type", "json", "mode", "object")))),
        new Node(
            "Kinesis sink",
            KinesisSinkDto.Config.class,
            (jobContext, factory) ->
                new KinesisSinkCommand(
                    "node",
                    jobContext,
                    new JsonConfigParser<>(KinesisSinkDto.Config.class),
                    new KinesisSinkConfigValidator(),
                    factory),
            Map.of(
                "regionStr", "us-east-1", "streamName", "stream", "encoding", JSON_LINES_ENCODING)),
        new Node(
            "SQS source",
            SqsSourceDto.Config.class,
            (jobContext, factory) ->
                new SqsSourceCommand(
                    "node",
                    jobContext,
                    new JsonConfigParser<>(SqsSourceDto.Config.class),
                    new SqsSourceConfigValidator(),
                    factory),
            Map.of(
                "regionStr",
                "us-east-1",
                "queueUrl",
                QUEUE_URL,
                "decoding",
                Decodings.autoCompressionConfig(Decodings.JSON_LINES))),
        new Node(
            "S3 event notification source",
            S3RealtimeSourceDto.Config.class,
            (jobContext, factory) ->
                new S3RealtimeSourceCommand(
                    "node",
                    jobContext,
                    new JsonConfigParser<>(S3RealtimeSourceDto.Config.class),
                    new S3RealtimeSourceConfigValidator(),
                    factory),
            Map.of(
                "regionStr",
                "us-east-1",
                "queueUrl",
                QUEUE_URL,
                "decoding",
                Decodings.autoCompressionConfig(Decodings.JSON_LINES))),
        new Node(
            "Kinesis source",
            KinesisSourceDto.Config.class,
            (jobContext, factory) ->
                new KinesisSourceCommand(
                    "node",
                    jobContext,
                    new JsonConfigParser<>(KinesisSourceDto.Config.class),
                    new KinesisSourceConfigValidator(),
                    factory),
            Map.of(
                "regionStr", "us-east-1",
                "streamName", "stream",
                "applicationName", "application",
                "decoding", Decodings.autoCompressionConfig(Decodings.JSON_LINES))));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("nodes")
  void roleEntry_isWhatTheNodeAsksTheFactoryToSignWith(Node node) {
    AwsClientFactory factory = mock(AwsClientFactory.class);
    IllegalStateException stopBeforeAnyClient = new IllegalStateException("stop");
    AwsCredentialsSource source = mock(AwsCredentialsSource.class);
    when(source.ownedBy(any())).thenThrow(stopBeforeAnyClient);
    when(factory.credentialsSource(ROLE)).thenReturn(source);

    Throwable startFailure =
        startFailure(node, factory, Map.of(CREDENTIAL_ID, ROLE_ENTRY), CREDENTIAL_ID, null);

    assertEquals(stopBeforeAnyClient, ExceptionUtils.getRootCause(startFailure));
    verify(factory).credentialsSource(ROLE);
    verifyNoMoreInteractions(factory);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("nodes")
  void roleAwsRefuses_failsTheStartWithTextThatNamesTheRole(Node node) {
    Throwable startFailure =
        startFailure(
            node,
            RoleTestSupport.factoryAwsRefuses(),
            Map.of(CREDENTIAL_ID, ROLE_ENTRY),
            CREDENTIAL_ID,
            null);

    AwsRoleException refused = ExceptionUtils.throwableOfType(startFailure, AwsRoleException.class);
    assertEquals(
        Optional.of(RoleTestSupport.notAssumedMessage(ROLE_ARN)), FleakErrorText.of(refused));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("nodes")
  void entryThatIsNoAwsCredential_failsTheStartAndBuildsNoClient(Node node) {
    AwsClientFactory factory = mock(AwsClientFactory.class);

    Throwable startFailure =
        startFailure(
            node,
            factory,
            Map.of(CREDENTIAL_ID, Map.of("key", "an-api-key-sentinel")),
            CREDENTIAL_ID,
            null);

    assertEquals(
        "the credential aws_credential is not an AWS access key, session or role",
        ExceptionUtils.getRootCause(startFailure).getMessage());
    assertEquals(
        List.of(),
        causeChainMessages(startFailure).stream()
            .filter(message -> message != null && message.contains("an-api-key-sentinel"))
            .toList());
    verifyNoInteractions(factory);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("nodes")
  void noCredential_signsWithTheIdentityOfTheProcess(Node node) {
    AwsClientFactory blankId = mock(AwsClientFactory.class);
    AwsClientFactory noEntry = mock(AwsClientFactory.class);
    AwsClientFactory keylessEntry = mock(AwsClientFactory.class);
    Map<String, Object> keyless = new HashMap<>();
    keyless.put(CREDENTIAL_ID, Map.of("username", "", "password", ""));

    startFailure(node, blankId, Map.of(), null, null);
    startFailure(node, noEntry, Map.of(), CREDENTIAL_ID, null);
    startFailure(node, keylessEntry, keyless, CREDENTIAL_ID, false);

    for (AwsClientFactory factory : List.of(blankId, noEntry, keylessEntry)) {
      verify(factory).credentialsSource(null);
      verifyNoMoreInteractions(factory);
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("nodes")
  void credentialRequiredAndNoneGiven_failsTheStartAndBuildsNoClient(Node node) {
    AwsClientFactory factory = mock(AwsClientFactory.class);

    Throwable blankId = startFailure(node, factory, Map.of(), null, true);
    Throwable noEntry = startFailure(node, factory, Map.of(), CREDENTIAL_ID, true);

    assertEquals(
        List.of(
            "this node must sign with an AWS credential, and credentialId is blank",
            "this node must sign with an AWS credential, and credentialId aws_credential gives"
                + " none"),
        List.of(
            ExceptionUtils.getRootCause(blankId).getMessage(),
            ExceptionUtils.getRootCause(noEntry).getMessage()));
    verifyNoInteractions(factory);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("nodes")
  void credentialRequiredAndAnEntryWithoutAKey_failsTheStartAndBuildsNoClient(Node node) {
    AwsClientFactory factory = mock(AwsClientFactory.class);

    Throwable keylessEntry =
        startFailure(
            node,
            factory,
            Map.of(CREDENTIAL_ID, Map.of("username", "", "password", "")),
            CREDENTIAL_ID,
            true);

    assertEquals(
        "this node must sign with an AWS credential, and credentialId aws_credential gives none",
        ExceptionUtils.getRootCause(keylessEntry).getMessage());
    verifyNoInteractions(factory);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("nodes")
  void credentialRequiredAndOneGiven_signsWithIt(Node node) {
    AwsClientFactory factory = mock(AwsClientFactory.class);

    startFailure(node, factory, Map.of(CREDENTIAL_ID, ACCESS_KEY_ENTRY), CREDENTIAL_ID, true);

    verify(factory).credentialsSource(ACCESS_KEY);
    verifyNoMoreInteractions(factory);
  }

  @Test
  void s3EventSourceCredentialRequiredAndNoneForItsObjects_failsTheStart() {
    Node source =
        nodes()
            .filter(node -> node.configClass() == S3RealtimeSourceDto.Config.class)
            .findFirst()
            .orElseThrow();
    Map<String, Object> config = new HashMap<>(source.config());
    config.put("s3CredentialId", "s3_credential");
    AwsClientFactory factory = mock(AwsClientFactory.class);
    AwsCredentialsSource queueCredentials = RoleTestSupport.credentialsSourceMock();
    when(factory.credentialsSource(ACCESS_KEY)).thenReturn(queueCredentials);

    Throwable startFailure =
        startFailure(
            new Node(source.name(), source.configClass(), source.command(), config),
            factory,
            Map.of(CREDENTIAL_ID, ACCESS_KEY_ENTRY),
            CREDENTIAL_ID,
            true);

    assertEquals(
        "this node must sign with an AWS credential, and credentialId s3_credential gives none",
        ExceptionUtils.getRootCause(startFailure).getMessage());
    verify(factory).credentialsSource(ACCESS_KEY);
    verifyNoMoreInteractions(factory);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("nodes")
  void credentialRequired_isWrittenOnlyWhenSetAndAnUnknownFieldIsRefused(Node node) {
    Map<String, Object> required = new HashMap<>(node.config());
    required.put("credentialRequired", true);
    Map<String, Object> fromALaterEngine = new HashMap<>(node.config());
    fromALaterEngine.put("aFieldOfALaterEngine", true);

    assertEquals(
        List.of(false, true),
        List.of(
            written(node, node.config()).containsKey("credentialRequired"),
            written(node, required).get("credentialRequired")));
    assertThrows(
        RuntimeException.class,
        () ->
            node.command()
                .apply(jobContext(Map.of()), mock())
                .parseAndValidateArg(fromALaterEngine));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("nodes")
  void whenCredentialsAreEnforced_validationTakesARoleEntryAndRefusesWhatIsNoAwsCredential(
      Node node) {
    Map<String, Object> config = new HashMap<>(node.config());
    config.put("credentialId", CREDENTIAL_ID);

    enforcing(node, Map.of(CREDENTIAL_ID, ROLE_ENTRY)).parseAndValidateArg(config);
    List<String> refusals =
        Stream.of(Map.<String, Object>of(CREDENTIAL_ID, Map.of("key", "an-api-key")), NO_ENTRY)
            .map(
                credentials ->
                    assertThrows(
                        RuntimeException.class,
                        () -> enforcing(node, credentials).parseAndValidateArg(config)))
            .map(refusal -> ExceptionUtils.getRootCause(refusal).getMessage())
            .toList();

    assertEquals(
        List.of(
            "the credential aws_credential is not an AWS access key, session or role",
            "no value found for key: aws_credential"),
        refusals);
  }

  private static OperatorCommand enforcing(Node node, Map<String, Object> credentials) {
    JobContext jobContext = jobContext(credentials);
    jobContext.getOtherProperties().put(MiscUtils.FLAG_ENFORCE_CREDENTIALS, true);
    return node.command().apply(jobContext, mock(AwsClientFactory.class));
  }

  private static Map<String, Object> written(Node node, Map<String, Object> config) {
    return OBJECT_MAPPER.convertValue(
        OBJECT_MAPPER.convertValue(config, node.configClass()), new TypeReference<>() {});
  }

  /** Starts the node; every case here ends before a client exists, so the start always fails. */
  private static Throwable startFailure(
      Node node,
      AwsClientFactory factory,
      Map<String, Object> credentials,
      String credentialId,
      Boolean credentialRequired) {
    Map<String, Object> config = new HashMap<>(node.config());
    if (credentialId != null) {
      config.put("credentialId", credentialId);
    }
    if (credentialRequired != null) {
      config.put("credentialRequired", credentialRequired);
    }
    OperatorCommand command = node.command().apply(jobContext(credentials), factory);
    command.parseAndValidateArg(config);
    Throwable failure =
        assertThrows(
            Throwable.class,
            () -> command.initialize(new MetricClientProvider.NoopMetricClientProvider()));
    assertTrue(failure instanceof RuntimeException, () -> "unexpected failure " + failure);
    return failure;
  }

  private static JobContext jobContext(Map<String, Object> credentials) {
    JobContext jobContext = TestUtils.buildJobContext(new HashMap<>());
    credentials.forEach(
        (id, entry) -> jobContext.getOtherProperties().put(id, new HashMap<>((Map<?, ?>) entry)));
    return jobContext;
  }
}
