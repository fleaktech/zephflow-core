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

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;

import java.util.Optional;
import java.util.stream.Stream;
import org.apache.commons.lang3.StringUtils;

/** The fields an AWS credential entry may carry; unknown ones make the entry unreadable. */
record AwsCredentialEntry(
    String username,
    String password,
    String sessionToken,
    String roleArn,
    String externalId,
    String sessionName,
    Boolean enforceExternalId) {

  static Optional<AwsCredential> read(Object entry) {
    AwsCredentialEntry fields;
    try {
      fields = OBJECT_MAPPER.convertValue(entry, AwsCredentialEntry.class);
    } catch (IllegalArgumentException unreadable) {
      throw new IllegalArgumentException("is not an AWS access key, session or role");
    }
    if (StringUtils.isNotBlank(fields.roleArn)) {
      return Optional.of(fields.role());
    }
    if (fields.externalId != null
        || fields.sessionName != null
        || fields.enforceExternalId != null) {
      throw new IllegalArgumentException("has role fields but no roleArn");
    }
    if (StringUtils.isAllBlank(fields.username, fields.password, fields.sessionToken)) {
      return Optional.empty();
    }
    if (StringUtils.isAnyBlank(fields.username, fields.password)) {
      throw new IllegalArgumentException("needs both username and password");
    }
    return Optional.of(
        StringUtils.isBlank(fields.sessionToken)
            ? new AwsCredential.AccessKey(fields.username, fields.password)
            : new AwsCredential.Session(fields.username, fields.password, fields.sessionToken));
  }

  private AwsCredential.Role role() {
    if (Stream.of(username, password, sessionToken).anyMatch(StringUtils::isNotBlank)) {
      throw new IllegalArgumentException("names a role and a key; it must be one of them");
    }
    if (!AwsCredential.ROLE_ARN.matcher(roleArn).matches()) {
      throw new IllegalArgumentException("has a roleArn that is not the ARN of an IAM role");
    }
    boolean enforce = Boolean.TRUE.equals(enforceExternalId);
    if (enforce && StringUtils.isBlank(externalId)) {
      throw new IllegalArgumentException("enforces an external ID but has none");
    }
    return new AwsCredential.Role(
        roleArn,
        StringUtils.trimToNull(externalId),
        StringUtils.defaultIfBlank(sessionName, AwsCredential.DEFAULT_SESSION_NAME),
        enforce);
  }
}
