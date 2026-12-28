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
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SplunkHecSinkCrashTest extends SinkCrashTestSupport {

  private final Queue<String> indexed = new ConcurrentLinkedQueue<>();
  private volatile boolean down;
  private FakeDestination splunk;

  @BeforeEach
  void startSplunk() throws Exception {
    splunk =
        new FakeDestination(
            request -> {
              if (down) {
                return new FakeDestination.Response(
                    503, "{\"text\":\"Server is busy\",\"code\":9}");
              }
              indexed.addAll(FakeDestination.idsIn(request.text()));
              return new FakeDestination.Response(200, "{\"text\":\"Success\",\"code\":0}");
            });
  }

  @AfterEach
  void stopSplunk() {
    splunk.close();
  }

  @Test
  void recordsHeldByAKilledWorkerAreDeliveredAfterARestart() throws Exception {
    down = true;
    produce(0, RECORDS);
    Process worker = startWorker();
    awaitRetryPastTheLimit(worker);
    crashWithRecordsHeld(worker, 0, 0, () -> down = false);
    awaitEveryRecordDelivered(startWorker());
  }

  private Process startWorker() throws Exception {
    return startWorker(
        "splunkhecsink",
        Map.of(
            "hecUrl",
            splunk.url() + "/services/collector/event",
            "credentialId",
            CREDENTIAL,
            "encoding",
            Map.of("format", Map.of("type", "json", "mode", "object"))),
        Map.of("key", "test-token"));
  }

  @Override
  Collection<String> delivered() {
    return indexed;
  }
}
