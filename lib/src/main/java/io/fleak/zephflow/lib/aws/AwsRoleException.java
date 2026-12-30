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

import lombok.Getter;
import software.amazon.awssdk.core.exception.SdkClientException;

/**
 * A role could not be used. It is an SDK client exception so that AWS clients pass it on unwrapped
 * when it is raised while they sign a request, and its message is Fleak's own.
 */
@Getter
public class AwsRoleException extends SdkClientException {

  public enum Reason {
    /** AWS refused the assume call, or it could not be made. */
    NOT_ASSUMED,
    /** AWS lets the role be assumed with an external ID that is not the one of its entry. */
    OPEN_WITHOUT_EXTERNAL_ID
  }

  private final Reason reason;
  private final String roleArn;

  AwsRoleException(Reason reason, String roleArn, String message, Throwable cause) {
    super(SdkClientException.builder().message(message).cause(cause));
    this.reason = reason;
    this.roleArn = roleArn;
  }
}
