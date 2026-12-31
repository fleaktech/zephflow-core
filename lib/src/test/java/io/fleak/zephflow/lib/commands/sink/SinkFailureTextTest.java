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
package io.fleak.zephflow.lib.commands.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.ScalarSinkCommand;
import io.fleak.zephflow.api.execution.EffectOutcome;
import io.fleak.zephflow.api.execution.ExecutionHooks;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.utils.LibraryExceptions;
import java.io.Serializable;
import java.net.ConnectException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.Test;

/**
 * A write that throws shows users a fixed sentence, never the client's or driver's own text, which
 * can name hosts. Sentences Fleak code wrote still reach them.
 */
class SinkFailureTextTest {
  private static final String CLIENT_TEXT = "Connection refused: db.internal.example.com:5432";
  private static final RecordFleakData RECORD = (RecordFleakData) FleakData.wrap(Map.of("id", 1));

  @Test
  void aThrowingFlushShowsAFixedSentence() {
    ScalarSinkCommand.SinkResult result = write(throwing(clientFailure()), null);

    assertEquals(
        new ScalarSinkCommand.SinkResult(
            1, 0, List.of(ErrorOutput.undelivered(RECORD, "Write to the destination failed"))),
        result);
  }

  @Test
  void aThrowingFlushNamesTheSqlState() {
    SQLException driverFailure =
        LibraryExceptions.create(
            SQLException.class,
            new Class<?>[] {String.class, String.class},
            "FATAL: no pg_hba.conf entry for host 10.0.0.5",
            "28000");

    ScalarSinkCommand.SinkResult result = write(throwing(driverFailure), null);

    assertEquals(
        new ScalarSinkCommand.SinkResult(
            1,
            0,
            List.of(
                ErrorOutput.undelivered(
                    RECORD, "Write to the destination failed (SQLSTATE 28000)"))),
        result);
  }

  @Test
  void aWrapperThatCopiesTheClientsTextShowsAFixedSentence() {
    ScalarSinkCommand.SinkResult result =
        write(throwing(new RuntimeException(clientFailure())), null);

    assertEquals(
        new ScalarSinkCommand.SinkResult(
            1, 0, List.of(ErrorOutput.undelivered(RECORD, "Write to the destination failed"))),
        result);
  }

  @Test
  void aSentenceFleakCodeWroteReachesUsers() {
    ScalarSinkCommand.SinkResult result =
        write(throwing(new IllegalStateException("Webhook endpoint refused the request")), null);

    assertEquals(
        new ScalarSinkCommand.SinkResult(
            1, 0, List.of(ErrorOutput.undelivered(RECORD, "Webhook endpoint refused the request"))),
        result);
  }

  @Test
  void aBoundedThrowingFlushShowsAFixedSentence() {
    ScalarSinkCommand.SinkResult result = write(throwing(clientFailure()), boundedHooks());

    assertEquals(
        new ScalarSinkCommand.SinkResult(
            1,
            0,
            List.of(new ErrorOutput(RECORD, "Write to the destination failed")),
            EffectOutcome.counted(1, 0, 0, 1, 0, "none")),
        result);
  }

  @Test
  void aBufferedSendThatThrowsShowsAFixedSentence() throws Exception {
    try (ThrowingBufferedFlusher flusher = new ThrowingBufferedFlusher(testModeJob())) {
      SimpleSinkCommand.FlushResult result = flusher.flush(events(), Map.of());

      assertEquals(
          new SimpleSinkCommand.FlushResult(
              0, 0, List.of(ErrorOutput.undelivered(RECORD, "Write to the destination failed"))),
          result);
    }
  }

  @Test
  void aReplayedSendThatThrowsShowsAFixedSentence() throws Exception {
    try (ThrowingBufferedFlusher flusher = new ThrowingBufferedFlusher(testModeJob())) {
      flusher.enableStoreForward(SinkStoreForward.noop(), failure -> false);

      SimpleSinkCommand.FlushResult result = flusher.flushNow(events(), Map.of());

      assertEquals(
          new SimpleSinkCommand.FlushResult(
              0, 0, List.of(new ErrorOutput(RECORD, "Write to the destination failed"))),
          result);
    }
  }

  @Test
  void aBoundedBufferedSliceThatThrowsShowsAFixedSentence() throws Exception {
    ExecutionHooks hooks = boundedHooks();
    try (ThrowingBufferedFlusher flusher =
        new ThrowingBufferedFlusher(JobContext.builder().executionHooks(hooks).build())) {
      SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events = events();
      RecordFleakData second = (RecordFleakData) FleakData.wrap(Map.of("id", 2));
      events.add(second, second);

      BoundedFlushException failure =
          assertThrows(
              BoundedFlushException.class, () -> flusher.flushBounded(events, Map.of(), hooks));

      assertEquals(
          List.of(new ErrorOutput(RECORD, "Write to the destination failed")),
          failure.result().errorOutputList());
    }
  }

  @Test
  void aScheduledFlushThatThrowsKeepsAFixedSentenceAsTheErrorSample() {
    SampleCounter sinkErrors = new SampleCounter();
    try (ThrowingBufferedFlusher flusher = new ThrowingBufferedFlusher(null, sinkErrors, true)) {
      flusher.flush(events(), Map.of());
      flusher.executeScheduledFlush();
    } catch (Exception unexpected) {
      throw new AssertionError(unexpected);
    }

    assertEquals(List.of("Write to the destination failed"), sinkErrors.samples);
  }

  private static ConnectException clientFailure() {
    return LibraryExceptions.create(
        ConnectException.class, new Class<?>[] {String.class}, CLIENT_TEXT);
  }

  private static SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events() {
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    events.add(RECORD, RECORD);
    return events;
  }

  private static JobContext testModeJob() {
    Map<String, Serializable> properties = new HashMap<>();
    properties.put(JobContext.FLAG_TEST_MODE, true);
    return JobContext.builder().otherProperties(properties).build();
  }

  private static SimpleSinkCommand.Flusher<RecordFleakData> throwing(Exception failure) {
    return new SimpleSinkCommand.Flusher<>() {
      @Override
      public SimpleSinkCommand.FlushResult flush(
          SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events, Map<String, String> tags)
          throws Exception {
        throw failure;
      }

      @Override
      public void close() {}
    };
  }

  private static ScalarSinkCommand.SinkResult write(
      SimpleSinkCommand.Flusher<RecordFleakData> flusher, ExecutionHooks hooks) {
    return SinkCommandHarness.write(flusher, (record, timestamp) -> record, List.of(RECORD), hooks);
  }

  private static ExecutionHooks boundedHooks() {
    return new ExecutionHooks(
        () -> {},
        new ExecutionHooks.Effects() {
          long id;

          @Override
          public long started() {
            return ++id;
          }

          @Override
          public void finished(long id, EffectOutcome outcome) {}
        },
        Runnable::run);
  }

  /** Sends fail with the client's text; scheduled flushes fail before the send. */
  private static final class ThrowingBufferedFlusher
      extends AbstractBufferedFlusher<RecordFleakData> {
    private final boolean failScheduledFlush;

    ThrowingBufferedFlusher(JobContext jobContext) {
      this(jobContext, new SampleCounter(), false);
    }

    ThrowingBufferedFlusher(
        JobContext jobContext, FleakCounter sinkErrorCounter, boolean failScheduledFlush) {
      super(null, jobContext, "node", new SampleCounter(), new SampleCounter(), sinkErrorCounter);
      this.failScheduledFlush = failScheduledFlush;
    }

    @Override
    protected int getBatchSize() {
      return failScheduledFlush ? 10 : 1;
    }

    @Override
    protected long retryDelayMillis(int attempt) {
      return 0;
    }

    @Override
    protected SimpleSinkCommand.FlushResult doFlushWithRecovery(
        List<Pair<RecordFleakData, RecordFleakData>> batch) {
      if (failScheduledFlush) {
        throw new RuntimeException(clientFailure());
      }
      return super.doFlushWithRecovery(batch);
    }

    @Override
    protected SimpleSinkCommand.FlushResult doFlush(
        List<Pair<RecordFleakData, RecordFleakData>> batch) throws Exception {
      throw clientFailure();
    }

    @Override
    protected void ensureCanWriteRecord(RecordFleakData record) {}

    @Override
    public void close() {
      stopFlushTimer();
    }
  }

  private static final class SampleCounter implements FleakCounter {
    private final List<String> samples = new ArrayList<>();

    @Override
    public void increase(Map<String, String> additionalTags) {}

    @Override
    public void increase(long n, Map<String, String> additionalTags) {}

    @Override
    public void recordErrorSample(String message) {
      samples.add(message);
    }
  }
}
