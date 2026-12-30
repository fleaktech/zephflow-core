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
package io.fleak.zephflow.lib.commands.kafkasink;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fleak.zephflow.api.metric.MetricClientProvider.NoopMetricClientProvider.NoopFleakCounter;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class StalledSendReporterTest {

  private long now;
  private long failures;
  private final StalledSendReporter reporter =
      new StalledSendReporter(
          "topic",
          new NoopFleakCounter() {
            @Override
            public void increase(long n, Map<String, String> tags) {
              failures += n;
            }

            @Override
            public void increase(Map<String, String> tags) {
              failures++;
            }
          },
          () -> now);

  @Test
  void countsOneFailureForEachThirtySecondsWithoutAnAcknowledgement() {
    reporter.started();
    reporter.started();

    assertEquals(0, failuresAfter(29));
    assertEquals(1, failuresAfter(1));
    assertEquals(1, failuresAfter(29));
    assertEquals(2, failuresAfter(1));
  }

  @Test
  void anAcknowledgementStartsTheWaitOver() {
    reporter.started();
    reporter.started();
    failuresAfter(20);
    reporter.acknowledged();

    assertEquals(0, failuresAfter(20));
    assertEquals(1, failuresAfter(10));
  }

  @Test
  void countsNothingWhileNoRecordWaits() {
    reporter.started();
    reporter.acknowledged();
    reporter.started();
    reporter.ended();
    assertEquals(0, failuresAfter(300));

    reporter.started();
    assertEquals(0, failuresAfter(29));
  }

  private long failuresAfter(int seconds) {
    now += TimeUnit.SECONDS.toNanos(seconds);
    reporter.check();
    return failures;
  }
}
