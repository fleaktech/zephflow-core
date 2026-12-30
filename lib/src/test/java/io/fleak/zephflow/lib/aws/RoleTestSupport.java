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
package io.fleak.zephflow.lib.aws;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.lib.credentials.AwsCredential;
import java.time.Duration;
import java.time.Instant;
import java.util.function.Function;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;
import software.amazon.awssdk.services.sts.model.StsException;

/** Fakes of AWS STS for tests of nodes that sign with a role. */
public final class RoleTestSupport {
  private RoleTestSupport() {}

  /** A factory whose roles are assumed through {@code stsClient} and never through AWS. */
  public static AwsClientFactory factoryAssumingThrough(StsClient stsClient) {
    return new AwsClientFactory() {
      @Override
      protected StsClient createStsClient(Region region) {
        return stsClient;
      }
    };
  }

  /** A factory for which AWS refuses every role. */
  public static AwsClientFactory factoryAwsRefuses() {
    StsClient stsClient = mock(StsClient.class);
    when(stsClient.assumeRole(any(AssumeRoleRequest.class))).thenThrow(accessDenied());
    return factoryAssumingThrough(stsClient);
  }

  /** The failure a client of a role raises when AWS refuses to renew the role's session. */
  public static AwsRoleException refusedByAws(String roleArn) {
    try {
      factoryAwsRefuses()
          .credentialsSource(new AwsCredential.Role(roleArn, null, "zephflow", false));
    } catch (AwsRoleException refused) {
      return refused;
    }
    throw new IllegalStateException("the role was assumed");
  }

  public static String notAssumedMessage(String roleArn) {
    return "Could not assume the AWS role " + roleArn + " (AccessDenied, HTTP 403)";
  }

  /** A source that hands itself to whatever is built to own it, as a real one does. */
  public static AwsCredentialsSource credentialsSourceMock() {
    AwsCredentialsSource source = mock(AwsCredentialsSource.class);
    when(source.ownedBy(any()))
        .thenAnswer(
            invocation ->
                invocation.<Function<AwsCredentialsSource, Object>>getArgument(0).apply(source));
    return source;
  }

  static AssumeRoleResponse session(String name, Duration lifetime) {
    return AssumeRoleResponse.builder()
        .credentials(
            Credentials.builder()
                .accessKeyId(name + "-key")
                .secretAccessKey(name + "-secret")
                .sessionToken(name + "-token")
                .expiration(Instant.now().plus(lifetime))
                .build())
        .build();
  }

  static StsException accessDenied() {
    String awsText = "User: arn:aws:iam::999999999999:user/sentinel is not authorized";
    return (StsException)
        StsException.builder()
            .message(awsText)
            .statusCode(403)
            .awsErrorDetails(
                AwsErrorDetails.builder().errorCode("AccessDenied").errorMessage(awsText).build())
            .build();
  }
}
