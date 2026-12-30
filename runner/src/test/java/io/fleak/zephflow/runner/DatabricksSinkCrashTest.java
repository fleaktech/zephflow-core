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
package io.fleak.zephflow.runner;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class DatabricksSinkCrashTest extends SinkCrashTestSupport {

  private FakeDatabricksWorkspace workspace;

  @BeforeEach
  void startWorkspace() throws Exception {
    workspace = new FakeDatabricksWorkspace();
  }

  @AfterEach
  void stopWorkspace() {
    workspace.close();
  }

  @Test
  void recordsHeldByAKilledWorkerAreDeliveredAfterARestart() throws Exception {
    workspace.down = true;
    produce(0, RECORDS);
    crashWithRecordsHeld(startWorker(), 0, 0, () -> workspace.down = false);
    awaitEveryRecordDelivered(startWorker());
  }

  private Process startWorker() throws Exception {
    return startWorker(
        "databrickssink",
        Map.of(
            "databricksCredentialId",
            CREDENTIAL,
            "volumePath",
            "/Volumes/main/test/staging",
            "tableName",
            FakeDatabricksWorkspace.TABLE,
            "warehouseId",
            "warehouse",
            "avroSchema",
            Map.of(
                "type",
                "record",
                "name",
                "Event",
                "fields",
                List.of(Map.of("name", "id", "type", List.of("null", "string"))))),
        workspace.credential());
  }

  @Override
  Collection<String> delivered() {
    return workspace.rows;
  }
}
