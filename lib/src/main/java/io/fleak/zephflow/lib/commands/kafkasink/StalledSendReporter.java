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

import io.fleak.zephflow.api.metric.FleakCounter;
import java.io.Closeable;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import lombok.extern.slf4j.Slf4j;

/**
 * Counts a write failure for every {@link #STALL} in which the broker acknowledged none of the
 * records sent to it. The producer retries on its own and reports nothing while it does.
 */
@Slf4j
final class StalledSendReporter implements Closeable {

  static final Duration STALL = Duration.ofSeconds(30);
  private static final Duration CHECK_INTERVAL = Duration.ofSeconds(5);

  private final String topic;
  private final FleakCounter writeFailureCounter;
  private final LongSupplier nanoTime;
  private final ScheduledExecutorService checks =
      Executors.newSingleThreadScheduledExecutor(
          Thread.ofPlatform().daemon().name("kafka-sink-stalled-sends").factory());
  private int outstanding;
  private long quietSince;

  StalledSendReporter(String topic, FleakCounter writeFailureCounter, LongSupplier nanoTime) {
    this.topic = topic;
    this.writeFailureCounter = writeFailureCounter;
    this.nanoTime = nanoTime;
  }

  void start() {
    checks.scheduleWithFixedDelay(
        this::check, CHECK_INTERVAL.toMillis(), CHECK_INTERVAL.toMillis(), TimeUnit.MILLISECONDS);
  }

  /** A record handed to the producer, or another call that waits for the broker. */
  synchronized void started() {
    if (outstanding++ == 0) {
      quietSince = nanoTime.getAsLong();
    }
  }

  synchronized void acknowledged() {
    quietSince = nanoTime.getAsLong();
    outstanding--;
  }

  synchronized void ended() {
    outstanding--;
  }

  synchronized void check() {
    long now = nanoTime.getAsLong();
    if (outstanding == 0 || now - quietSince < STALL.toNanos()) {
      return;
    }
    quietSince = now;
    writeFailureCounter.increase(Map.of());
    log.warn(
        "No answer from Kafka for topic {} for {} s, still retrying ({} waiting). If the broker is"
            + " up, check its address, the credentials and that the topic exists",
        topic,
        STALL.toSeconds(),
        outstanding);
  }

  @Override
  public void close() {
    checks.shutdownNow();
  }
}
