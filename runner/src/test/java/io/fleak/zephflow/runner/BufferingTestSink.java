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

import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.DeliveryNotConfirmedException;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.metric.MetricClientProvider.NoopMetricClientProvider.NoopFleakCounter;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.noop.NoopConfigParser;
import io.fleak.zephflow.lib.commands.noop.NoopConfigValidator;
import io.fleak.zephflow.lib.commands.sink.AbstractBufferedFlusher;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.SinkExecutionContext;
import io.fleak.zephflow.lib.commands.sink.SinkStoreForward;
import java.io.IOException;
import java.lang.ref.WeakReference;
import java.net.ConnectException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.apache.commons.lang3.tuple.Pair;

/**
 * A sink on the buffered sinks' own base class, whose destination rejects the records with one of
 * the hosts in {@code rejects} once their batch is sent. It has no flush timer.
 */
class BufferingTestSink extends SimpleSinkCommand<RecordFleakData> {
  final List<List<String>> sent = new CopyOnWriteArrayList<>();
  final CountDownLatch sending = new CountDownLatch(1);
  final AtomicBoolean closedWhileSending = new AtomicBoolean();
  volatile CountDownLatch destinationAnswers = new CountDownLatch(0);
  volatile boolean destinationDown;
  volatile boolean givesUp;
  volatile Consumer<String> beforeTaking = host -> {};
  volatile Consumer<List<String>> beforeSending = hosts -> {};

  /** The records taken so far, for a test that counts those still in memory. */
  final Queue<WeakReference<RecordFleakData>> taken = new ConcurrentLinkedQueue<>();

  private volatile boolean closed;
  private final int batchSize;
  private final Set<String> rejects;

  BufferingTestSink(int batchSize, String... rejects) {
    super(
        "sink",
        JobContext.builder().metricTags(Map.of("service", "s", "env", "test")).build(),
        new NoopConfigParser(),
        new NoopConfigValidator());
    this.batchSize = batchSize;
    this.rejects = Set.of(rejects);
  }

  @Override
  public String commandName() {
    return "bufferingtestsink";
  }

  @Override
  protected int batchSize() {
    return Integer.MAX_VALUE;
  }

  @Override
  protected ExecutionContext createExecutionContext(
      MetricClientProvider metricClientProvider,
      JobContext jobContext,
      CommandConfig commandConfig,
      String nodeId) {
    NoopFleakCounter counter = new NoopFleakCounter();
    return new SinkExecutionContext<>(
        new Flusher(),
        (event, ts) -> {
          beforeTaking.accept(host(event));
          taken.add(new WeakReference<>(event));
          return event;
        },
        counter,
        counter,
        counter,
        counter,
        counter);
  }

  /** How many of the records are still in memory, once no more than {@code expected} are. */
  static long inMemory(Collection<WeakReference<RecordFleakData>> records, long expected) {
    long alive;
    int attempts = 0;
    do {
      alive = inMemoryAfterOneCollection(records);
    } while (alive > expected && ++attempts < 50);
    return alive;
  }

  static long inMemoryAfterOneCollection(Collection<WeakReference<RecordFleakData>> records) {
    System.gc();
    return records.stream().filter(record -> record.get() != null).count();
  }

  @Override
  public DeliveryCheck markDelivery() throws Exception {
    if (!givesUp) {
      return super.markDelivery();
    }
    return new DeliveryCheck() {
      @Override
      public boolean isDelivered() {
        return false;
      }

      @Override
      public void awaitDelivered() {
        throw new DeliveryNotConfirmedException("sink", new IllegalStateException("given up"));
      }
    };
  }

  private static String host(RecordFleakData event) {
    return (String) event.unwrap().get("host");
  }

  private final class Flusher extends AbstractBufferedFlusher<RecordFleakData> {
    Flusher() {
      super(
          null,
          null,
          "sink",
          new NoopFleakCounter(),
          new NoopFleakCounter(),
          new NoopFleakCounter());
      enableStoreForward(SinkStoreForward.noop(), ConnectException.class::isInstance);
    }

    @Override
    protected int getBatchSize() {
      return batchSize;
    }

    @Override
    protected FlushResult doFlush(List<Pair<RecordFleakData, RecordFleakData>> batch)
        throws Exception {
      sending.countDown();
      beforeSending.accept(batch.stream().map(pair -> host(pair.getRight())).toList());
      destinationAnswers.await();
      if (destinationDown) {
        throw new ConnectException("refused");
      }
      closedWhileSending.compareAndSet(false, closed);
      sent.add(batch.stream().map(pair -> host(pair.getRight())).toList());
      List<ErrorOutput> errors = new ArrayList<>();
      for (Pair<RecordFleakData, RecordFleakData> pair : batch) {
        if (rejects.contains(host(pair.getRight()))) {
          errors.add(new ErrorOutput(pair.getLeft(), "too large"));
        }
      }
      return new FlushResult(batch.size() - errors.size(), 0, errors);
    }

    @Override
    protected void ensureCanWriteRecord(RecordFleakData record) {}

    @Override
    public void close() throws IOException {
      closed = true;
      stopFlushTimer();
      List<Pair<RecordFleakData, RecordFleakData>> rest = swapBufferIfNotEmpty();
      if (!rest.isEmpty()) {
        handleOutOfBandFlushErrors(executeFlushOutOfBand(rest, Map.of()));
      }
    }
  }
}
