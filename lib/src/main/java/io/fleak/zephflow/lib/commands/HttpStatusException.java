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
package io.fleak.zephflow.lib.commands;

import lombok.Getter;

/**
 * An HTTP response with an error status. The message names only the status: the response body is
 * the endpoint's own text and can name hosts or echo the request.
 */
@Getter
public class HttpStatusException extends RuntimeException {
  private final int statusCode;

  public HttpStatusException(int statusCode) {
    super("HTTP request failed with status " + statusCode);
    this.statusCode = statusCode;
  }
}
