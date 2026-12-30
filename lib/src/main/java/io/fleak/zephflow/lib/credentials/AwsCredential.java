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

import java.io.Serializable;
import java.util.Optional;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

/**
 * What an AWS node signs with, as the entry under its credential id says: an access key, a session
 * someone else obtained, or a role to assume from the identity of the process.
 */
public sealed interface AwsCredential extends Serializable {

  String DEFAULT_SESSION_NAME = "zephflow";

  Pattern ROLE_ARN = Pattern.compile("arn:aws[a-z-]*:iam::\\d{12}:role/[!-~]+");

  record AccessKey(String accessKeyId, String secretAccessKey) implements AwsCredential {
    @Override
    public String toString() {
      return "AccessKey[" + accessKeyId + "]";
    }
  }

  /** Temporary credentials, used as given and never renewed. */
  record Session(String accessKeyId, String secretAccessKey, String sessionToken)
      implements AwsCredential {
    @Override
    public String toString() {
      return "Session[" + accessKeyId + "]";
    }
  }

  /**
   * @param externalId null when the role's trust policy asks for none
   * @param enforceExternalId refuse the role when AWS lets it be assumed with another external ID
   */
  record Role(
      String roleArn, @Nullable String externalId, String sessionName, boolean enforceExternalId)
      implements AwsCredential {}

  /**
   * Empty when the entry holds no key, which means the identity of the process.
   *
   * @throws IllegalArgumentException when the entry is not an access key, a session or a role. The
   *     message never quotes the entry.
   */
  static Optional<AwsCredential> fromEntry(Object entry) {
    return AwsCredentialEntry.read(entry);
  }
}
