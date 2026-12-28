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

import java.time.Duration;
import java.util.Objects;

/**
 * What a sink does with records when the worker or the destination fails.
 *
 * @param mode the configuration this describes, or null when the sink has only one
 * @param buffer the records held in memory by default, or null when the destination answers each
 *     write before the sink returns
 * @param storeAndForward the local disk queue of this mode, or null
 * @param duplicatesPossible whether an outage or a crash can deliver a record twice
 * @param crashTest the test class that kills a worker and finds every record delivered
 * @param knownGap a failure on which the sink gives records up, or null
 */
public record SinkDeliveryContract(
    String mode,
    Guarantee guarantee,
    Buffer buffer,
    StoreAndForward storeAndForward,
    boolean duplicatesPossible,
    String crashTest,
    String knownGap) {

  public enum Guarantee {
    AT_LEAST_ONCE,
    /** Losing records on a failure is the documented behavior. */
    BEST_EFFORT,
    /** Tests do not show that every record survives a failure. */
    NOT_YET_VERIFIED
  }

  public sealed interface Buffer {}

  public record RecordBuffer(int maxRecords, Duration maxWait) implements Buffer {}

  public record MemoryBuffer(long maxBytes) implements Buffer {}

  /** Records that do not fit under {@code defaultMaxBytes} are dropped as sink errors. */
  public record StoreAndForward(long defaultMaxBytes) {}

  public SinkDeliveryContract {
    Objects.requireNonNull(guarantee, "guarantee");
    boolean tested = crashTest != null && !crashTest.isBlank();
    if (tested != (guarantee == Guarantee.AT_LEAST_ONCE)) {
      throw new IllegalArgumentException("at-least-once, and only it, names a crash test");
    }
    if (knownGap != null && guarantee == Guarantee.AT_LEAST_ONCE) {
      throw new IllegalArgumentException("a sink with a known gap is not at-least-once");
    }
  }

  public static SinkDeliveryContract atLeastOnce(String crashTest) {
    return of(Guarantee.AT_LEAST_ONCE, crashTest);
  }

  public static SinkDeliveryContract bestEffort() {
    return of(Guarantee.BEST_EFFORT, null);
  }

  public static SinkDeliveryContract notYetVerified() {
    return of(Guarantee.NOT_YET_VERIFIED, null);
  }

  private static SinkDeliveryContract of(Guarantee guarantee, String crashTest) {
    return new SinkDeliveryContract(null, guarantee, null, null, true, crashTest, null);
  }

  public SinkDeliveryContract inMode(String mode) {
    return new SinkDeliveryContract(
        mode, guarantee, buffer, storeAndForward, duplicatesPossible, crashTest, knownGap);
  }

  public SinkDeliveryContract buffering(int maxRecords, long maxWaitMillis) {
    return buffering(new RecordBuffer(maxRecords, Duration.ofMillis(maxWaitMillis)));
  }

  public SinkDeliveryContract buffering(Buffer buffer) {
    return new SinkDeliveryContract(
        mode, guarantee, buffer, storeAndForward, duplicatesPossible, crashTest, knownGap);
  }

  public SinkDeliveryContract storingAndForwarding(long defaultMaxBytes) {
    return new SinkDeliveryContract(
        mode,
        guarantee,
        buffer,
        new StoreAndForward(defaultMaxBytes),
        duplicatesPossible,
        crashTest,
        knownGap);
  }

  public SinkDeliveryContract givingUpOn(String knownGap) {
    return new SinkDeliveryContract(
        mode, guarantee, buffer, storeAndForward, duplicatesPossible, crashTest, knownGap);
  }
}
