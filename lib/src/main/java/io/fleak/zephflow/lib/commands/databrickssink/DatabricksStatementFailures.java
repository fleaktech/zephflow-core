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

import com.databricks.sdk.core.DatabricksError;
import com.databricks.sdk.service.sql.StatementState;
import io.fleak.zephflow.lib.commands.databrickssink.DatabricksSqlExecutor.StatementExecutionException;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.commons.lang3.exception.ExceptionUtils;

/** What a failed COPY INTO of parked records says about them, by Databricks' error conditions. */
final class DatabricksStatementFailures {
  private static final Pattern CONDITION = Pattern.compile("\\[([A-Z][A-Z0-9_]+)[.\\]]");

  /** Conditions about a value. Their SQLSTATEs also cover settings, columns and outages. */
  private static final Set<String> VALUE_CONDITIONS =
      Set.of(
          "ARITHMETIC_OVERFLOW",
          "CANNOT_PARSE_DECIMAL",
          "CANNOT_PARSE_TIMESTAMP",
          "CAST_INVALID_INPUT",
          "CAST_OVERFLOW",
          "CAST_OVERFLOW_IN_TABLE_INSERT",
          "CHECK_CONSTRAINT_VIOLATION",
          "CONVERSION_INVALID_INPUT",
          "DATETIME_FIELD_OUT_OF_BOUNDS",
          "DATETIME_OVERFLOW",
          "DELTA_CAST_OVERFLOW_IN_TABLE_WRITE",
          "DELTA_EXCEED_CHAR_VARCHAR_LIMIT",
          "DELTA_FAILED_CAST_PARTITION_VALUE",
          "DELTA_NOT_NULL_CONSTRAINT_VIOLATED",
          "DELTA_PARTITION_COLUMN_CAST_FAILED",
          "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES",
          "DIVIDE_BY_ZERO",
          "DUPLICATED_MAP_KEY",
          "EXCEED_LIMIT_LENGTH",
          "INVALID_UTF8_STRING",
          "NOT_NULL_CONSTRAINT_VIOLATION",
          "NULL_MAP_KEY",
          "NUMERIC_OUT_OF_SUPPORTED_RANGE",
          "NUMERIC_VALUE_OUT_OF_RANGE");

  /** For a message that names no condition: truncation, overflow, a bad cast, a violated check. */
  private static final Set<String> VALUE_STATES =
      Set.of("22001", "22003", "22008", "22018", "23001");

  private DatabricksStatementFailures() {}

  /** Whether the statement failed on what a record holds, and not for every record. */
  static boolean refusesRecord(StatementExecutionException failure) {
    if (failure.state() != StatementState.FAILED) {
      return false;
    }
    String condition = condition(failure);
    return condition != null
        ? VALUE_CONDITIONS.contains(condition)
        : failure.sqlState() != null && VALUE_STATES.contains(failure.sqlState());
  }

  private static String condition(StatementExecutionException failure) {
    Matcher condition =
        CONDITION.matcher(failure.serviceMessage() == null ? "" : failure.serviceMessage());
    return condition.find() ? condition.group(1) : null;
  }

  /** DELTA_POST_COMMIT_HOOK_FAILED: the table was written before the statement failed. */
  static boolean committed(StatementExecutionException failure) {
    return failure.state() == StatementState.FAILED && "2DKD0".equals(failure.sqlState());
  }

  /** The files have to be uploaded again. A damaged table has the same SQLSTATE, 42K03. */
  static boolean filesAreGone(StatementExecutionException failure) {
    return failure.state() == StatementState.FAILED && "PATH_NOT_FOUND".equals(condition(failure));
  }

  /** False once Databricks has forgotten the statement: its result is kept for a limited time. */
  static boolean mayStillRun(StatementExecutionException failure) {
    DatabricksError answer = ExceptionUtils.throwableOfType(failure, DatabricksError.class);
    return failure.state() == null && (answer == null || answer.getStatusCode() != 404);
  }
}
