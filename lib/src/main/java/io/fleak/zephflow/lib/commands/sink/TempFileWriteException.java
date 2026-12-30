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
package io.fleak.zephflow.lib.commands.sink;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.io.IOException;
import org.apache.commons.lang3.exception.ExceptionUtils;

/**
 * A local write of a batch's temporary file failed. The cause names the local path, so the message
 * does not.
 */
public final class TempFileWriteException extends Exception {
  public TempFileWriteException(String message, Throwable cause) {
    super(message, cause);
  }

  /**
   * Whether the disk refused the write, as a full one does, rather than the encoder the records.
   */
  boolean isStorageFailure() {
    // Jackson reports records it cannot encode as an IOException
    return ExceptionUtils.getThrowableList(getCause()).stream()
        .anyMatch(t -> t instanceof IOException && !(t instanceof JsonProcessingException));
  }
}
