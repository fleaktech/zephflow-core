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
package io.fleak.zephflow.lib.commands.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fleak.zephflow.api.DeliveryNotConfirmedException;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.structure.RecordFleakData;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class SimpleSourceCommandDeliveryFailureTest {

  private final AtomicInteger commits = new AtomicInteger();
  private final AtomicInteger terminations = new AtomicInteger();

  @Test
  void anUnconfirmedDeliveryEndsTheSourceWithTheFailureAndNoCommit() {
    DeliveryNotConfirmedException unconfirmed =
        new DeliveryNotConfirmedException("sink", new IllegalStateException("no broker ack"));

    DeliveryNotConfirmedException thrown =
        assertThrows(
            DeliveryNotConfirmedException.class,
            () ->
                runOneFetch(
                    acceptor(
                        () -> {
                          throw unconfirmed;
                        })));

    assertSame(unconfirmed, thrown);
    assertEquals(0, commits.get());
    assertEquals(1, terminations.get());
  }

  @Test
  void anyOtherFailureAtTheBarrierFailsTheRunToo() {
    SourceEventAcceptor acceptor =
        acceptor(
            () -> {
              throw new IllegalStateException("not a delivery failure");
            });

    assertThrows(IllegalStateException.class, () -> runOneFetch(acceptor));

    assertEquals(0, commits.get());
    assertEquals(1, terminations.get());
  }

  private void runOneFetch(SourceEventAcceptor acceptor) {
    Fetcher<String> fetcher =
        new Fetcher<>() {
          @Override
          public List<String> fetch() {
            return List.of("a", "b", "c");
          }

          @Override
          public Committer committer() {
            return commits::incrementAndGet;
          }

          @Override
          public void close() {}
        };
    SourceLoopHarness.run(fetcher, SourceLoopHarness.oneEventPerRecord(), acceptor, null);
  }

  private SourceEventAcceptor acceptor(Runnable beforeCommit) {
    return new SourceEventAcceptor() {
      @Override
      public void accept(List<RecordFleakData> records) {}

      @Override
      public void beforeCommit() {
        beforeCommit.run();
      }

      @Override
      public void terminate() {
        terminations.incrementAndGet();
      }
    };
  }
}
