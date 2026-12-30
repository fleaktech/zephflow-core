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
package io.fleak.zephflow.lib.commands.kinesissource;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import software.amazon.kinesis.coordinator.Scheduler;

class KinesisSourceFetcherCredentialsTest {

  @Test
  void close_stopsTheSchedulerAndThenClosesItsCredentials() throws Exception {
    Scheduler scheduler = mock(Scheduler.class);
    AwsCredentialsSource credentials = mock(AwsCredentialsSource.class);
    KinesisSourceFetcher fetcher =
        new KinesisSourceFetcher(
            credentials, () -> scheduler, Duration.ofSeconds(1), Duration.ofSeconds(1));

    fetcher.close();

    InOrder closes = inOrder(scheduler, credentials);
    closes.verify(scheduler).shutdown();
    closes.verify(credentials).close();
  }

  @Test
  void close_closesTheCredentialsWhenTheSchedulerCannotBeStopped() {
    Scheduler scheduler = mock(Scheduler.class);
    IllegalStateException notStopped = new IllegalStateException("the scheduler did not stop");
    doThrow(notStopped).when(scheduler).shutdown();
    AwsCredentialsSource credentials = mock(AwsCredentialsSource.class);
    KinesisSourceFetcher fetcher =
        new KinesisSourceFetcher(
            credentials, () -> scheduler, Duration.ofSeconds(1), Duration.ofSeconds(1));

    assertSame(notStopped, assertThrows(IllegalStateException.class, fetcher::close));

    verify(credentials).close();
  }
}
