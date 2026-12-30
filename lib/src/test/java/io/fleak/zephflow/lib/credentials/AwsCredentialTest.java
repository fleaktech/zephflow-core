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
package io.fleak.zephflow.lib.credentials;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class AwsCredentialTest {
  private static final String ROLE_ARN = "arn:aws:iam::123456789012:role/reader";

  @ParameterizedTest(name = "{0}")
  @MethodSource("readableEntries")
  void readsAnEntry(String name, Object entry, Optional<AwsCredential> expected) {
    assertEquals(expected, AwsCredential.fromEntry(entry));
  }

  static Stream<Arguments> readableEntries() {
    Map<String, Object> blankKey = new HashMap<>();
    blankKey.put("username", "");
    blankKey.put("password", null);
    return Stream.of(
        Arguments.of(
            "access key",
            Map.of("username", "AKIAEXAMPLE", "password", "secret"),
            Optional.of(new AwsCredential.AccessKey("AKIAEXAMPLE", "secret"))),
        Arguments.of(
            "access key object",
            new UsernamePasswordCredential("AKIAEXAMPLE", "secret"),
            Optional.of(new AwsCredential.AccessKey("AKIAEXAMPLE", "secret"))),
        Arguments.of(
            "session",
            Map.of("username", "ASIAEXAMPLE", "password", "secret", "sessionToken", "token"),
            Optional.of(new AwsCredential.Session("ASIAEXAMPLE", "secret", "token"))),
        Arguments.of(
            "role with defaults",
            Map.of("roleArn", ROLE_ARN),
            Optional.of(new AwsCredential.Role(ROLE_ARN, null, "zephflow", false))),
        Arguments.of(
            "role with everything",
            Map.of(
                "roleArn",
                "arn:aws-us-gov:iam::123456789012:role/path/reader",
                "externalId",
                "organization-external-id",
                "sessionName",
                "fleak-workflow",
                "enforceExternalId",
                true),
            Optional.of(
                new AwsCredential.Role(
                    "arn:aws-us-gov:iam::123456789012:role/path/reader",
                    "organization-external-id",
                    "fleak-workflow",
                    true))),
        Arguments.of("no key at all", Map.of(), Optional.empty()),
        Arguments.of("a blank key", blankKey, Optional.empty()));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("unreadableEntries")
  void refusesAnEntryWithoutQuotingIt(String expectedMessage, Object entry) {
    IllegalArgumentException refused =
        assertThrows(IllegalArgumentException.class, () -> AwsCredential.fromEntry(entry));

    assertEquals(expectedMessage, refused.getMessage());
    assertEquals(null, refused.getCause());
  }

  static Stream<Arguments> unreadableEntries() {
    return Stream.of(
        Arguments.of(
            "is not an AWS access key, session or role", Map.of("key", "an-api-key-sentinel")),
        Arguments.of(
            "is not an AWS access key, session or role",
            Map.of("roleArn", ROLE_ARN, "durationSeconds", 43200)),
        Arguments.of("is not an AWS access key, session or role", "a-string-sentinel"),
        Arguments.of(
            "names a role and a key; it must be one of them",
            Map.of("roleArn", ROLE_ARN, "username", "AKIAEXAMPLE", "password", "secret")),
        Arguments.of(
            "has a roleArn that is not the ARN of an IAM role",
            Map.of("roleArn", "arn:aws:iam::123456789012:user/reader")),
        Arguments.of(
            "has a roleArn that is not the ARN of an IAM role",
            Map.of("roleArn", "arn:aws:sts::123456789012:assumed-role/reader/session")),
        Arguments.of(
            "enforces an external ID but has none",
            Map.of("roleArn", ROLE_ARN, "enforceExternalId", true)),
        Arguments.of("has role fields but no roleArn", Map.of("externalId", "an-external-id")),
        Arguments.of("has role fields but no roleArn", Map.of("roleArn", " ")),
        Arguments.of("needs both username and password", Map.of("username", "AKIAEXAMPLE")),
        Arguments.of(
            "needs both username and password",
            Map.of("password", "secret", "sessionToken", "token")));
  }
}
