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
import io.fleak.zephflow.lib.commands.databrickssink.DatabricksSqlExecutor.StatementExecutionException;

/** Tells a statement that failed on what a record holds from one that fails for every record. */
final class DatabricksRecordRefusal {

  private DatabricksRecordRefusal() {}

  /**
   * SQLSTATE class 23 is a violated constraint and class 22 a value that cannot be stored. In class
   * 22, though, 22005, 2200G and 22KDx say that the columns of the table and the sink differ or
   * that the setup is wrong. A missing table or permission is class 42.
   */
  static boolean isRefusal(StatementExecutionException failure) {
    String sqlState = failure.sqlState();
    if (failure.state() != StatementState.FAILED || sqlState == null) {
      return false;
    }
    return sqlState.startsWith("23")
        || sqlState.startsWith("22")
            && !sqlState.equals("22005")
            && !sqlState.equals("2200G")
            && !sqlState.startsWith("22KD");
  }
}
