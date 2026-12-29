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
package io.fleak.zephflow.lib.commands.source;

/**
 * A failure that no later run gets past on its own, so the run fails with this message instead of
 * ending as if the source had nothing to read.
 */
public class SourceFailedException extends RuntimeException {
  public SourceFailedException(String message) {
    super(message);
  }

  public SourceFailedException(String message, Throwable cause) {
    super(message, cause);
  }
}
