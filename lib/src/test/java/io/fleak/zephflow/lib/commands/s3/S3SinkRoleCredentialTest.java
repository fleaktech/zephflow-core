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
package io.fleak.zephflow.lib.commands.s3;

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.aws.RoleTestSupport;
import io.fleak.zephflow.lib.commands.JsonConfigParser;
import io.fleak.zephflow.lib.credentials.AwsCredential;
import io.fleak.zephflow.lib.serdes.encode.EncodeTestSupport;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class S3SinkRoleCredentialTest {

  /**
   * Before roles existed the sink read a role entry as no credential and built its client on the
   * default chain, so it wrote with whatever identity the process had.
   */
  @Test
  void roleEntry_neverSignsWithTheIdentityOfTheProcess() throws Exception {
    AwsCredential role =
        new AwsCredential.Role(
            "arn:aws:iam::123456789012:role/reader", "organization-external-id", "zephflow", false);
    AwsClientFactory awsClientFactory = mock(AwsClientFactory.class);
    AwsCredentialsSource roleSessions = RoleTestSupport.credentialsSourceMock();
    AwsClientFactory.S3TransferResources transferResources =
        mock(AwsClientFactory.S3TransferResources.class);
    when(awsClientFactory.credentialsSource(role)).thenReturn(roleSessions);
    when(awsClientFactory.s3TransferResources("us-east-1", roleSessions, null))
        .thenReturn(transferResources);
    JobContext jobContext = TestUtils.buildJobContext(new HashMap<>());
    jobContext
        .getOtherProperties()
        .put(
            "role_credential",
            new HashMap<>(
                Map.of(
                    "roleArn", "arn:aws:iam::123456789012:role/reader",
                    "externalId", "organization-external-id")));
    S3SinkCommand command =
        new S3SinkCommand(
            "s3Node",
            jobContext,
            new JsonConfigParser<>(S3SinkDto.Config.class),
            new S3SinkConfigValidator(),
            awsClientFactory);
    S3SinkDto.Config config =
        S3SinkDto.Config.builder()
            .regionStr("us-east-1")
            .bucketName("bucket")
            .keyName("key")
            .credentialId("role_credential")
            .batchSize(10)
            .flushIntervalMillis(1000)
            .encoding(EncodeTestSupport.format("{\"type\":\"json\",\"mode\":\"lines\"}"))
            .build();
    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));

    command.initialize(new MetricClientProvider.NoopMetricClientProvider());

    verify(awsClientFactory).credentialsSource(role);
    verify(awsClientFactory).s3TransferResources("us-east-1", roleSessions, null);
    verifyNoMoreInteractions(awsClientFactory);
    verify(roleSessions, never()).close();
    command.terminate();
    verify(transferResources).close();
  }
}
