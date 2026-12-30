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

import io.fleak.zephflow.lib.aws.AwsRoleException.Reason;
import io.fleak.zephflow.lib.credentials.AwsCredential;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import lombok.experimental.UtilityClass;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.StsException;

@UtilityClass
class AssumedRole {
  static final Duration RENEW_BEFORE_EXPIRY = Duration.ofMinutes(5);
  static final Duration BLOCK_BEFORE_EXPIRY = Duration.ofMinutes(1);

  private static final Map<String, Region> ALWAYS_ENABLED_REGION_BY_PARTITION =
      Map.of(
          "aws", Region.US_EAST_1,
          "aws-cn", Region.CN_NORTH_1,
          "aws-us-gov", Region.US_GOV_WEST_1);

  static Region stsRegion(AwsCredential.Role role) {
    String partition = role.roleArn().split(":", 3)[1];
    Region region = ALWAYS_ENABLED_REGION_BY_PARTITION.get(partition);
    if (region == null) {
      throw new IllegalArgumentException(
          "roles of the partition " + partition + " are not supported");
    }
    return region;
  }

  static AwsCredentialsSource assume(AwsCredential.Role role, StsClient stsClient) {
    StsAssumeRoleCredentialsProvider sessions =
        StsAssumeRoleCredentialsProvider.builder()
            .stsClient(stsClient)
            .refreshRequest(request(role, role.externalId()))
            .prefetchTime(RENEW_BEFORE_EXPIRY)
            .staleTime(BLOCK_BEFORE_EXPIRY)
            .build();
    AwsCredentialsProvider provider = () -> resolve(sessions, role.roleArn());
    try {
      if (role.enforceExternalId()) {
        refuseWhenOpenWithoutExternalId(role, stsClient);
      }
      provider.resolveCredentials();
    } catch (RuntimeException | Error failure) {
      sessions.close();
      stsClient.close();
      throw failure;
    }
    return new AwsCredentialsSource(provider, List.of(sessions, stsClient));
  }

  private static AssumeRoleRequest request(AwsCredential.Role role, String externalId) {
    return AssumeRoleRequest.builder()
        .roleArn(role.roleArn())
        .roleSessionName(role.sessionName())
        .externalId(externalId)
        .build();
  }

  private static AwsCredentials resolve(AwsCredentialsProvider sessions, String roleArn) {
    try {
      return sessions.resolveCredentials();
    } catch (SdkException failure) {
      throw notAssumed(roleArn, failure);
    }
  }

  /**
   * Asks for the role with an external ID that is not the role's. AWS allows that when the trust
   * policy has no external ID condition, or one that accepts any value.
   */
  private static void refuseWhenOpenWithoutExternalId(
      AwsCredential.Role role, StsClient stsClient) {
    try {
      stsClient.assumeRole(request(role, UUID.randomUUID().toString()));
    } catch (StsException failure) {
      if (failure.awsErrorDetails() != null
          && "AccessDenied".equals(failure.awsErrorDetails().errorCode())) {
        return;
      }
      throw notAssumed(role.roleArn(), failure);
    } catch (SdkException failure) {
      throw notAssumed(role.roleArn(), failure);
    }
    throw new AwsRoleException(
        Reason.OPEN_WITHOUT_EXTERNAL_ID,
        role.roleArn(),
        "The AWS role "
            + role.roleArn()
            + " can be assumed without its external ID. The role's trust policy must require it"
            + " in an sts:ExternalId condition.",
        null);
  }

  private static AwsRoleException notAssumed(String roleArn, SdkException failure) {
    return new AwsRoleException(
        Reason.NOT_ASSUMED,
        roleArn,
        AwsErrors.describe("Could not assume the AWS role " + roleArn, failure),
        failure);
  }
}
