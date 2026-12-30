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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fleak.zephflow.lib.aws.AwsRoleException.Reason;
import io.fleak.zephflow.lib.credentials.AwsCredential;
import java.util.List;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import software.amazon.awssdk.services.sts.StsClient;

/**
 * Manual check against REAL AWS that a role is assumed from the identity of the process. Disabled
 * unless the env vars are set, so it never runs in CI. It only calls STS (AssumeRole and
 * GetCallerIdentity) and changes nothing.
 *
 * <pre>
 *   # the process's own identity comes from the default AWS chain and must be trusted by the roles
 *   export AWS_ROLE_TEST_ROLE_ARN=arn:aws:iam::123456789012:role/fleak-role-test
 *   export AWS_ROLE_TEST_EXTERNAL_ID=...     # the external ID the role's trust policy asks for
 *   export AWS_ROLE_TEST_OPEN_ROLE_ARN=...   # optional: a role whose trust policy asks for none
 *   ./gradlew :lib:test --tests io.fleak.zephflow.lib.aws.AssumeRoleRealAwsManualTest
 * </pre>
 */
@Tag("manual")
@EnabledIfEnvironmentVariable(named = "AWS_ROLE_TEST_ROLE_ARN", matches = ".+")
@EnabledIfEnvironmentVariable(named = "AWS_ROLE_TEST_EXTERNAL_ID", matches = ".+")
class AssumeRoleRealAwsManualTest {
  private static final String ROLE_ARN = System.getenv("AWS_ROLE_TEST_ROLE_ARN");
  private static final String EXTERNAL_ID = System.getenv("AWS_ROLE_TEST_EXTERNAL_ID");
  private static final String OPEN_ROLE_ARN = System.getenv("AWS_ROLE_TEST_OPEN_ROLE_ARN");
  private static final String SESSION_NAME = "zephflow-manual-test";

  private final AwsClientFactory factory = new AwsClientFactory();

  @Test
  void realAws_signsAsTheRoleAndKeepsTheExternalIdCondition() {
    AwsCredential.Role role = new AwsCredential.Role(ROLE_ARN, EXTERNAL_ID, SESSION_NAME, true);

    try (AwsCredentialsSource source = factory.credentialsSource(role);
        StsClient asTheRole =
            StsClient.builder()
                .region(AssumedRole.stsRegion(role))
                .credentialsProvider(source.provider())
                .build()) {
      assertEquals(sessionArn(ROLE_ARN), asTheRole.getCallerIdentity().arn());
    }
  }

  @Test
  void realAws_refusesTheRoleWithAnotherExternalId() {
    AwsRoleException refused =
        assertThrows(
            AwsRoleException.class,
            () ->
                factory.credentialsSource(
                    new AwsCredential.Role(
                        ROLE_ARN, EXTERNAL_ID + "-not-it", SESSION_NAME, false)));

    assertEquals(
        List.of(
            Reason.NOT_ASSUMED,
            "Could not assume the AWS role " + ROLE_ARN + " (AccessDenied, HTTP 403)"),
        List.of(refused.getReason(), refused.getMessage()));
  }

  @Test
  @EnabledIfEnvironmentVariable(named = "AWS_ROLE_TEST_OPEN_ROLE_ARN", matches = ".+")
  void realAws_refusesARoleThatCanBeAssumedWithoutItsExternalId() {
    AwsRoleException refused =
        assertThrows(
            AwsRoleException.class,
            () ->
                factory.credentialsSource(
                    new AwsCredential.Role(OPEN_ROLE_ARN, EXTERNAL_ID, SESSION_NAME, true)));

    assertEquals(Reason.OPEN_WITHOUT_EXTERNAL_ID, refused.getReason());
  }

  /** arn:aws:iam::1:role/path/name becomes arn:aws:sts::1:assumed-role/name/session. */
  private static String sessionArn(String roleArn) {
    String[] parts = roleArn.split(":");
    String roleName = roleArn.substring(roleArn.lastIndexOf('/') + 1);
    return "arn:%s:sts::%s:assumed-role/%s/%s"
        .formatted(parts[1], parts[4], roleName, SESSION_NAME);
  }
}
