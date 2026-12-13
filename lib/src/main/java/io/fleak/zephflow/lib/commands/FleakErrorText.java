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

import java.util.Arrays;
import java.util.Optional;
import java.util.Set;
import lombok.experimental.UtilityClass;
import org.apache.commons.lang3.StringUtils;

/**
 * Tells the text Fleak code wrote for a failure from the text a client library or driver wrote.
 * Library text can name hosts, buckets, object keys or URLs, so errors users see carry only text
 * Fleak code wrote.
 */
@UtilityClass
public class FleakErrorText {
  private static final String FLEAK_PACKAGE = "io.fleak.";

  /** Helpers that Fleak code calls to throw with a message it wrote. */
  private static final Set<String> THROW_HELPERS =
      Set.of("com.google.common.base.Preconditions", "java.util.Objects");

  /**
   * The failure's message when Fleak code wrote it: the exception is a Fleak type or Fleak code
   * constructed it, and the message does not copy its cause's. A wrapper whose message is only its
   * cause's {@code toString()} stands for its cause.
   */
  public static Optional<String> of(Throwable failure) {
    Throwable current = failure;
    while (current != null && current.getMessage() != null) {
      String message = current.getMessage();
      Throwable cause = current.getCause();
      if (cause != null && message.equals(cause.toString())) {
        current = cause;
        continue;
      }
      if (copiesCauseText(message, cause) || !writtenByFleak(current)) {
        return Optional.empty();
      }
      return Optional.of(message);
    }
    return Optional.empty();
  }

  private static boolean copiesCauseText(String message, Throwable cause) {
    return cause != null
        && StringUtils.isNotBlank(cause.getMessage())
        && message.contains(cause.getMessage());
  }

  private static boolean writtenByFleak(Throwable failure) {
    if (failure.getClass().getName().startsWith(FLEAK_PACKAGE)) {
      return true;
    }
    return Arrays.stream(failure.getStackTrace())
        .map(StackTraceElement::getClassName)
        .filter(className -> !THROW_HELPERS.contains(className))
        .findFirst()
        .map(className -> className.startsWith(FLEAK_PACKAGE))
        .orElse(false);
  }
}
