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
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * A local write of a batch's temporary file failed. The cause names the local path, so the message
 * does not.
 */
public final class TempFileWriteException extends Exception {
  public TempFileWriteException(String message, Throwable cause) {
    super(message, cause);
  }

  /**
   * The I/O error of a disk that refused the write, as a full one does; empty when the encoder
   * refused the records.
   */
  Optional<IOException> storageFailure() {
    return storageFailure(getCause());
  }

  /**
   * As {@link #storageFailure()}, for any failure of a local write. Suppressed failures count: a
   * writer that fails on a record can also fail to close its file on a full disk.
   */
  public static Optional<IOException> storageFailure(Throwable failure) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    Deque<Throwable> pending = new ArrayDeque<>(List.of(failure));
    IOException found = null;
    while (!pending.isEmpty()) {
      Throwable current = pending.removeFirst();
      if (!seen.add(current)) {
        continue;
      }
      // Jackson reports records it cannot encode as an IOException
      if (current instanceof IOException io && !(io instanceof JsonProcessingException)) {
        found = io;
      }
      if (current.getCause() != null) {
        pending.add(current.getCause());
      }
      Collections.addAll(pending, current.getSuppressed());
    }
    return Optional.ofNullable(found);
  }
}
