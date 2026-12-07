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
package io.fleak.zephflow.lib.commands.databrickssink;

import com.databricks.sdk.service.sql.StatementState;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureClassifier;
import java.nio.file.FileSystemException;
import org.apache.commons.lang3.exception.ExceptionUtils;

/**
 * A statement that ran and failed rejected the records; the flusher isolates them. A local file
 * system error is not a destination problem either. Every other upload or validation failure means
 * Databricks could not be reached or did not answer.
 */
final class DatabricksDestinationFailureClassifier implements DestinationFailureClassifier {

  @Override
  public boolean isDestinationFailure(Throwable failure) {
    return !isRejectedStatement(failure) && !isLocalFileFailure(failure);
  }

  private static boolean isRejectedStatement(Throwable failure) {
    return failure instanceof DatabricksSqlExecutor.StatementExecutionException statement
        && statement.state() == StatementState.FAILED
        && !statement.outcomeUnknown();
  }

  private static boolean isLocalFileFailure(Throwable failure) {
    return ExceptionUtils.indexOfType(failure, FileSystemException.class) >= 0;
  }
}
