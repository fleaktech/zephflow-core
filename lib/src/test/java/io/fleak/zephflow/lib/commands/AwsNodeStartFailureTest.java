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

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.aws.RoleTestSupport;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.commands.s3.S3SinkCommand;
import io.fleak.zephflow.lib.commands.s3.S3SinkConfigValidator;
import io.fleak.zephflow.lib.commands.s3.S3SinkDto;
import io.fleak.zephflow.lib.commands.s3realtimesource.S3RealtimeSourceCommand;
import io.fleak.zephflow.lib.commands.s3realtimesource.S3RealtimeSourceConfigValidator;
import io.fleak.zephflow.lib.commands.s3realtimesource.S3RealtimeSourceDto;
import io.fleak.zephflow.lib.commands.sqssource.SqsSourceCommand;
import io.fleak.zephflow.lib.commands.sqssource.SqsSourceConfigValidator;
import io.fleak.zephflow.lib.commands.sqssource.SqsSourceDto;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.InOrder;
import org.mockito.invocation.InvocationOnMock;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.transfer.s3.S3TransferManager;
import software.amazon.awssdk.utils.SdkAutoCloseable;

/** A start that fails after a node built its AWS client closes the client and the role session. */
class AwsNodeStartFailureTest {
  private static final String CREDENTIAL_ID = "aws_credential";
  private static final Map<String, Object> ROLE_ENTRY =
      Map.of("roleArn", "arn:aws:iam::123456789012:role/reader");
  private static final String QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/123456789012/q";

  record Node(
      String name,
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
                Map.of("format", Map.of("type", "json", "mode", "lines")))),
        new Node(
            "SQS source",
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
                Decodings.autoCompressionConfig(Decodings.JSON_LINES))));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("nodes")
  void deadLetterWriterThatCannotBeBuilt_closesTheClientAndThenTheRoleSession(Node node) {
    StsClient stsClient = mock(StsClient.class);
    when(stsClient.assumeRole(any(AssumeRoleRequest.class)))
        .thenReturn(RoleTestSupport.session("first", Duration.ofHours(1)));
    SdkAutoCloseable client = mock(SdkAutoCloseable.class);
    JobContext jobContext = TestUtils.buildJobContext(new HashMap<>());
    jobContext.getOtherProperties().put(CREDENTIAL_ID, new HashMap<>(ROLE_ENTRY));
    jobContext.setDlqConfig(new JobContext.DlqConfig() {});
    Map<String, Object> config = new HashMap<>(node.config());
    config.put("credentialId", CREDENTIAL_ID);
    OperatorCommand command = node.command().apply(jobContext, factory(stsClient, client));
    command.parseAndValidateArg(config);

    assertThrows(
        RuntimeException.class,
        () -> command.initialize(new MetricClientProvider.NoopMetricClientProvider()));

    InOrder closes = inOrder(client, stsClient);
    closes.verify(client).close();
    closes.verify(stsClient).close();
  }

  /** Every client the factory hands out closes {@code client} when it is closed. */
  private static AwsClientFactory factory(StsClient stsClient, SdkAutoCloseable client) {
    SqsClient sqsClient = mock(SqsClient.class, invocation -> closing(client, invocation));
    S3AsyncClient uploads = mock(S3AsyncClient.class, invocation -> closing(client, invocation));
    return new AwsClientFactory() {
      @Override
      protected StsClient createStsClient(Region region) {
        return stsClient;
      }

      @Override
      public SqsClient sqsClient(String regionStr, AwsCredentialsSource credentials) {
        return sqsClient;
      }

      @Override
      public S3TransferResources s3TransferResources(
          String regionStr, AwsCredentialsSource credentials, String s3EndpointOverride) {
        return new S3TransferResources(uploads, mock(S3TransferManager.class), credentials);
      }
    };
  }

  private static Object closing(SdkAutoCloseable client, InvocationOnMock invocation) {
    if (invocation.getMethod().getName().equals("close")) {
      client.close();
    }
    return null;
  }
}
