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

import java.util.ArrayList;
import java.util.List;
import lombok.experimental.UtilityClass;
import org.apache.commons.lang3.StringUtils;

/**
 * Builds the error texts users see for a destination failure: a fixed sentence plus the provider's
 * error code and HTTP status. Never the provider's own message, which can name hosts, buckets,
 * object keys or URLs.
 */
@UtilityClass
public class DestinationErrors {

  /**
   * @param code the provider's error code, or null when it gave none
   * @param httpStatus the HTTP status, or null when there was no HTTP response
   */
  public static String describe(String sentence, String code, Integer httpStatus) {
    List<String> details = new ArrayList<>();
    if (StringUtils.isNotBlank(code)) {
      details.add(code);
    }
    if (httpStatus != null) {
      details.add("HTTP " + httpStatus);
    }
    if (details.isEmpty()) {
      return sentence;
    }
    return sentence + " (" + String.join(", ", details) + ")";
  }

  public static String describe(String sentence, String code) {
    return describe(sentence, code, null);
  }
}
