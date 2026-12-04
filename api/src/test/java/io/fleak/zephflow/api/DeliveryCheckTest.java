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
package io.fleak.zephflow.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class DeliveryCheckTest {

  @Test
  void deliveredIsAlwaysDeliveredAndAwaitsNothing() throws Exception {
    assertTrue(DeliveryCheck.DELIVERED.isDelivered());
    DeliveryCheck.DELIVERED.awaitDelivered();
  }

  @Test
  void allOfNoPendingCheckIsDelivered() {
    assertSame(DeliveryCheck.DELIVERED, DeliveryCheck.allOf(List.of()));
    assertSame(
        DeliveryCheck.DELIVERED,
        DeliveryCheck.allOf(List.of(DeliveryCheck.DELIVERED, DeliveryCheck.DELIVERED)));
  }

  @Test
  void allOfOnePendingCheckIsThatCheck() {
    FakeCheck pending = new FakeCheck("pending", new ArrayList<>());

    assertSame(pending, DeliveryCheck.allOf(List.of(DeliveryCheck.DELIVERED, pending)));
  }

  @Test
  void allOfSeveralChecksIsDeliveredOnlyOnceEveryCheckIs() {
    List<String> awaited = new ArrayList<>();
    FakeCheck first = new FakeCheck("first", awaited);
    FakeCheck second = new FakeCheck("second", awaited);
    DeliveryCheck combined = DeliveryCheck.allOf(List.of(first, DeliveryCheck.DELIVERED, second));

    assertFalse(combined.isDelivered());
    first.delivered = true;
    assertFalse(combined.isDelivered());
    second.delivered = true;
    assertTrue(combined.isDelivered());
  }

  @Test
  void allOfSeveralChecksAwaitsEveryCheckInOrder() throws Exception {
    List<String> awaited = new ArrayList<>();
    DeliveryCheck combined =
        DeliveryCheck.allOf(
            List.of(new FakeCheck("first", awaited), new FakeCheck("second", awaited)));

    combined.awaitDelivered();

    assertEquals(List.of("first", "second"), awaited);
  }

  @Test
  void commitBarrierSinkMarksDeliveryByWaitingForConfirmation() throws Exception {
    CommitBarrierSink sink = mock(CommitBarrierSink.class, CALLS_REAL_METHODS);

    assertSame(DeliveryCheck.DELIVERED, sink.markDelivery());

    verify(sink).awaitDeliveryConfirmation();
  }

  @Test
  void sourceEventAcceptorMarksDeliveryByRunningBeforeCommit() {
    SourceEventAcceptor acceptor = mock(SourceEventAcceptor.class, CALLS_REAL_METHODS);

    assertSame(DeliveryCheck.DELIVERED, acceptor.markDelivery());

    verify(acceptor).beforeCommit();
  }

  private static final class FakeCheck implements DeliveryCheck {
    private final String name;
    private final List<String> awaited;
    private boolean delivered;

    private FakeCheck(String name, List<String> awaited) {
      this.name = name;
      this.awaited = awaited;
    }

    @Override
    public boolean isDelivered() {
      return delivered;
    }

    @Override
    public void awaitDelivered() {
      awaited.add(name);
    }
  }
}
