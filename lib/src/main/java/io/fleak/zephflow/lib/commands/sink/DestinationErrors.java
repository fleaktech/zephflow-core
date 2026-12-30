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

import io.fleak.zephflow.lib.commands.FleakErrorText;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import lombok.experimental.UtilityClass;
import org.apache.commons.lang3.StringUtils;

/**
 * Builds the error texts users see for a destination failure: a fixed sentence plus the provider's
 * error code and HTTP status. Never the provider's own message, which can name hosts, buckets,
 * object keys or URLs.
 */
@UtilityClass
public class DestinationErrors {
  public static final String WRITE_FAILED = "Write to the destination failed";
  private static final Pattern ERROR_CODE = Pattern.compile("[A-Za-z][A-Za-z0-9_.:-]{0,63}");

  /**
   * The text users see for a write that threw {@code failure}: the sentence Fleak code wrote for
   * it, or a fixed sentence with the SQL state a driver gave.
   */
  public static String describe(Throwable failure) {
    return FleakErrorText.of(failure).orElseGet(() -> describe(WRITE_FAILED, sqlState(failure)));
  }

  /**
   * {@code value} when it reads as a provider error code, such as {@code InvalidStream} or {@code
   * invalid_client}; null for anything else a response put in its code field.
   */
  public static String errorCodeOrNull(String value) {
    return value != null && ERROR_CODE.matcher(value).matches() ? value : null;
  }

  /** Whether an HTTP status is about the destination or its access, not about what was sent. */
  public static boolean isDestinationStatus(int status) {
    return status == 401
        || status == 403
        || status == 404
        || status == 408
        || status == 429
        || status >= 500;
  }

  private static String sqlState(Throwable failure) {
    for (Throwable current = failure;
        current != null && current != current.getCause();
        current = current.getCause()) {
      if (current instanceof SQLException driverFailure
          && StringUtils.isNotBlank(driverFailure.getSQLState())) {
        return "SQLSTATE " + driverFailure.getSQLState();
      }
    }
    return null;
  }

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
