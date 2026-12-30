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

import io.fleak.zephflow.lib.commands.sink.DestinationErrors;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import lombok.experimental.UtilityClass;
import software.amazon.awssdk.awscore.exception.AwsServiceException;

/** Error texts for a failed AWS call, as {@link DestinationErrors} builds them. */
@UtilityClass
public class AwsErrors {

  /**
   * {@code sentence} plus the AWS error code and HTTP status when the service answered. A role that
   * could not be used says so itself, whatever the request was.
   */
  public static String describe(String sentence, Throwable failure) {
    Throwable current = failure;
    while ((current instanceof CompletionException || current instanceof ExecutionException)
        && current.getCause() != null) {
      current = current.getCause();
    }
    if (current instanceof AwsRoleException roleFailure) {
      return roleFailure.getMessage();
    }
    if (!(current instanceof AwsServiceException serviceFailure)) {
      return sentence;
    }
    String code =
        serviceFailure.awsErrorDetails() == null
            ? null
            : serviceFailure.awsErrorDetails().errorCode();
    Integer status = serviceFailure.statusCode() > 0 ? serviceFailure.statusCode() : null;
    return DestinationErrors.describe(sentence, code, status);
  }
}
