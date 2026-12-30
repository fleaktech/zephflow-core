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
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.commands.kinesissource.KinesisSourceFetcher.SchedulerWithClients;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import software.amazon.kinesis.coordinator.Scheduler;

/** The fetcher closes the AWS clients of a scheduler once that scheduler has stopped. */
class KinesisSourceFetcherClientsTest {
  private final Scheduler scheduler = mock(Scheduler.class);
  private final AutoCloseable clients = mock(AutoCloseable.class);
  private final AwsCredentialsSource credentials = mock(AwsCredentialsSource.class);

  @Test
  void close_stopsTheSchedulerThenClosesItsClientsThenTheCredentials() throws Exception {
    KinesisSourceFetcher fetcher = fetcher(new SchedulerWithClients(scheduler, clients));

    fetcher.close();

    InOrder closes = inOrder(scheduler, clients, credentials);
    closes.verify(scheduler).shutdown();
    closes.verify(clients).close();
    closes.verify(credentials).close();
  }

  @Test
  void close_closesTheClientsAndTheCredentialsWhenTheSchedulerCannotBeStopped() throws Exception {
    IllegalStateException notStopped = new IllegalStateException("the scheduler did not stop");
    doThrow(notStopped).when(scheduler).shutdown();
    KinesisSourceFetcher fetcher = fetcher(new SchedulerWithClients(scheduler, clients));

    assertSame(notStopped, assertThrows(IllegalStateException.class, fetcher::close));

    InOrder closes = inOrder(clients, credentials);
    closes.verify(clients).close();
    closes.verify(credentials).close();
  }

  @Test
  void pause_closesTheClientsOfTheStoppedSchedulerAndKeepsTheCredentials() throws Exception {
    when(scheduler.startGracefulShutdown()).thenReturn(CompletableFuture.completedFuture(true));
    KinesisSourceFetcher fetcher = fetcher(new SchedulerWithClients(scheduler, clients));

    fetcher.pause();

    InOrder calls = inOrder(scheduler, clients);
    calls.verify(scheduler).startGracefulShutdown();
    calls.verify(clients).close();
    verify(credentials, never()).close();
  }

  @Test
  void resume_runsOnNewClientsWhichCloseWithTheFetcher() throws Exception {
    when(scheduler.startGracefulShutdown()).thenReturn(CompletableFuture.completedFuture(true));
    Scheduler resumed = mock(Scheduler.class);
    AutoCloseable resumedClients = mock(AutoCloseable.class);
    KinesisSourceFetcher fetcher =
        fetcher(
            new SchedulerWithClients(scheduler, clients),
            new SchedulerWithClients(resumed, resumedClients));
    fetcher.pause();

    fetcher.resume();
    verify(resumed, timeout(5000)).run();
    verify(resumedClients, never()).close();
    fetcher.close();

    verify(clients).close();
    InOrder closes = inOrder(resumed, resumedClients);
    closes.verify(resumed).shutdown();
    closes.verify(resumedClients).close();
  }

  private KinesisSourceFetcher fetcher(SchedulerWithClients... built) {
    Iterator<SchedulerWithClients> schedulers = List.of(built).iterator();
    return new KinesisSourceFetcher(
        schedulers::next, credentials, Duration.ofSeconds(1), Duration.ofSeconds(1));
  }
}
