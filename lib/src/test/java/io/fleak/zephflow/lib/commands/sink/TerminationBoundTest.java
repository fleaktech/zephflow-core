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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fleak.zephflow.lib.commands.sink.TerminationBound.TerminationDeadlineException;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class TerminationBoundTest {
  private static final Duration SHORT = Duration.ofMillis(300);
  private static final Duration LINGER = Duration.ofSeconds(3);

  private final TerminationBound bound = new TerminationBound();
  private final AtomicReference<Instant> callerWriteEnded = new AtomicReference<>();
  private final CountDownLatch neverReleased = new CountDownLatch(1);

  @AfterEach
  void clearInterrupt() {
    Thread.interrupted();
  }

  @Test
  void aWriteBeforeTerminationReturnsTheCallsResult() throws Exception {
    assertEquals("written", bound.write(() -> "written"));
    assertFalse(bound.terminationStarted());
  }

  @Test
  void aWriteRethrowsTheCallsException() {
    IOException failure = new IOException("refused");

    IOException thrown =
        assertThrows(
            IOException.class,
            () ->
                bound.write(
                    () -> {
                      throw failure;
                    }));

    assertSame(failure, thrown);
  }

  @Test
  void aWriteRethrowsTheCallsError() {
    AssertionError failure = new AssertionError("broken");

    AssertionError thrown =
        assertThrows(
            AssertionError.class,
            () ->
                bound.write(
                    () -> {
                      throw failure;
                    }));

    assertSame(failure, thrown);
  }

  @Test
  void aWriteAfterTheDeadlineFailsWithoutStarting() {
    AtomicBoolean started = new AtomicBoolean();
    bound.startTermination(Instant.now().minusSeconds(1));

    assertThrows(
        TerminationDeadlineException.class, () -> bound.write(() -> started.getAndSet(true)));

    assertFalse(started.get());
  }

  @Test
  void aWriteStillRunningAtTheDeadlineIsCutShort() {
    bound.startTermination(Instant.now().plus(SHORT));

    assertThrows(TerminationDeadlineException.class, () -> bound.write(this::waitForever));
  }

  @Test
  void aLaterDeadlineDoesNotPostponeAnEarlierOne() {
    bound.startTermination(Instant.now().plus(SHORT));
    bound.startTermination(Instant.now().plus(Duration.ofHours(1)));
    Instant start = Instant.now();

    assertThrows(TerminationDeadlineException.class, () -> bound.write(this::waitForever));

    assertTrue(Duration.between(start, Instant.now()).compareTo(Duration.ofSeconds(30)) < 0);
  }

  @Test
  void anEarlierDeadlineEndsAWriteWaitingForALaterOne() throws Exception {
    bound.startTermination(Instant.now().plus(Duration.ofHours(1)));
    CompletableFuture<Throwable> outcome = writeInTheBackground();
    awaitWaiting(outcome);

    bound.startTermination(Instant.now().plus(SHORT));

    assertEquals(TerminationDeadlineException.class, outcome.get(30, TimeUnit.SECONDS).getClass());
  }

  @Test
  void startingTerminationEndsAWriteWaitingWithNoDeadline() throws Exception {
    CompletableFuture<Throwable> outcome = writeInTheBackground();
    awaitWaiting(outcome);

    bound.startTermination(Instant.now().plus(SHORT));

    assertEquals(TerminationDeadlineException.class, outcome.get(30, TimeUnit.SECONDS).getClass());
  }

  @Test
  void anInterruptedCallerPassesItsInterruptToTheWorkerAndKeepsIt() throws Exception {
    Thread.currentThread().interrupt();

    boolean workerInterrupted = bound.write(() -> Thread.currentThread().isInterrupted());

    assertTrue(workerInterrupted);
    assertTrue(Thread.currentThread().isInterrupted());
  }

  @Test
  void anInterruptWhileWaitingIsPassedToTheWorker() throws Exception {
    CompletableFuture<Boolean> callerKeptInterrupt = new CompletableFuture<>();
    Thread thread =
        Thread.ofPlatform()
            .start(
                () -> {
                  try {
                    bound.write(this::waitForever);
                  } catch (Exception expected) {
                    // The worker ends with InterruptedException once interrupted.
                  }
                  callerKeptInterrupt.complete(Thread.currentThread().isInterrupted());
                });
    awaitState(thread, Thread.State.WAITING);

    thread.interrupt();

    assertTrue(callerKeptInterrupt.get(30, TimeUnit.SECONDS));
  }

  @Test
  void closeBeforeTerminationRunsOnTheCaller() throws IOException {
    AtomicReference<Thread> closedOn = new AtomicReference<>();

    bound.close(() -> closedOn.set(Thread.currentThread()));

    assertSame(Thread.currentThread(), closedOn.get());
  }

  @Test
  void closeAfterTerminationThatHangsIsLeftAtTheDeadline() {
    bound.startTermination(Instant.now().plus(SHORT));

    assertThrows(
        TerminationDeadlineException.class,
        () ->
            bound.close(
                () -> {
                  try {
                    neverReleased.await();
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                  }
                }));
  }

  @Test
  void closeAfterTerminationRethrowsTheClosersIOException() {
    IOException failure = new IOException("not closed");
    bound.startTermination(Instant.now().plus(Duration.ofHours(1)));

    IOException thrown =
        assertThrows(
            IOException.class,
            () ->
                bound.close(
                    () -> {
                      throw failure;
                    }));

    assertSame(failure, thrown);
  }

  @Test
  void aCallerWriteBeforeTerminationRunsOnTheCaller() throws Exception {
    assertSame(Thread.currentThread(), bound.writeOnCaller(Thread::currentThread));
  }

  @Test
  void aCallerWriteAfterTerminationStartsRunsOnAWorker() throws Exception {
    bound.startTermination(Instant.now().plus(Duration.ofHours(1)));

    assertNotSame(Thread.currentThread(), bound.writeOnCaller(Thread::currentThread));
  }

  @Test
  void aCallerWriteAfterTheDeadlineFailsWithoutStarting() {
    AtomicBoolean started = new AtomicBoolean();
    bound.startTermination(Instant.now().minusSeconds(1));

    assertThrows(
        TerminationDeadlineException.class,
        () -> bound.writeOnCaller(() -> started.getAndSet(true)));

    assertFalse(started.get());
  }

  record CallerWriteOutcome(String result, String failure, boolean callerLeftInterrupted) {}

  @Test
  void aCallerWriteStillRunningAtTheDeadlineIsCutShortAndLeavesNoInterrupt() throws Exception {
    CompletableFuture<CallerWriteOutcome> outcome = callerWriteInTheBackground(this::waitForever);
    Instant deadline = Instant.now().plus(SHORT);

    bound.startTermination(deadline);

    CallerWriteOutcome cutShort = outcome.get(30, TimeUnit.SECONDS);
    assertEquals(
        new CutAtTheDeadline(
            new CallerWriteOutcome(null, "TerminationDeadlineException", false), false),
        new CutAtTheDeadline(cutShort, callerWriteEnded.get().isBefore(deadline)));
  }

  record CutAtTheDeadline(CallerWriteOutcome outcome, boolean endedBeforeTheDeadline) {}

  @Test
  void anEarlierDeadlineCutsACallerWriteWaitingForALaterOne() throws Exception {
    CompletableFuture<CallerWriteOutcome> outcome = callerWriteInTheBackground(this::waitForever);
    bound.startTermination(Instant.now().plus(Duration.ofHours(1)));

    bound.startTermination(Instant.now().plus(SHORT));

    assertEquals(
        new CallerWriteOutcome(null, "TerminationDeadlineException", false),
        outcome.get(30, TimeUnit.SECONDS));
  }

  @Test
  void aCallerWriteThatEndsBeforeTheDeadlineIsNotInterrupted() throws Exception {
    CountDownLatch destinationAnswered = new CountDownLatch(1);
    CompletableFuture<CallerWriteOutcome> outcome =
        callerWriteInTheBackground(
            () -> {
              destinationAnswered.await();
              return "written";
            },
            LINGER);

    bound.startTermination(Instant.now().plus(LINGER.dividedBy(2)));
    destinationAnswered.countDown();

    assertEquals(new CallerWriteOutcome("written", null, false), outcome.get(30, TimeUnit.SECONDS));
  }

  @Test
  void aCallerWriteThatIgnoresTheInterruptKeepsItsResultAndLeavesNoInterrupt() throws Exception {
    CountDownLatch interrupted = new CountDownLatch(1);
    CountDownLatch destinationAnswered = new CountDownLatch(1);
    CompletableFuture<CallerWriteOutcome> outcome =
        callerWriteInTheBackground(
            () -> {
              try {
                destinationAnswered.await();
              } catch (InterruptedException ignoredByTheClient) {
                interrupted.countDown();
                Thread.currentThread().interrupt();
              }
              awaitUninterruptibly(destinationAnswered);
              return "written";
            });

    bound.startTermination(Instant.now().plus(SHORT));
    assertTrue(interrupted.await(30, TimeUnit.SECONDS), "the write was never interrupted");
    destinationAnswered.countDown();

    assertEquals(new CallerWriteOutcome("written", null, false), outcome.get(30, TimeUnit.SECONDS));
  }

  @Test
  void anInterruptOfACallerWriteStaysWithTheCaller() throws Exception {
    AtomicReference<Thread> caller = new AtomicReference<>();
    CompletableFuture<CallerWriteOutcome> outcome =
        callerWriteInTheBackground(
            () -> {
              caller.set(Thread.currentThread());
              return waitForever();
            });
    awaitState(awaitSet(caller), Thread.State.WAITING);

    caller.get().interrupt();

    assertEquals(
        new CallerWriteOutcome(null, "InterruptedException", true),
        outcome.get(30, TimeUnit.SECONDS));
  }

  /**
   * Completes once the write ended and a wait past the deadline showed whether an interrupt came.
   */
  private CompletableFuture<CallerWriteOutcome> callerWriteInTheBackground(Callable<Object> write)
      throws InterruptedException {
    return callerWriteInTheBackground(write, SHORT.multipliedBy(2));
  }

  /**
   * The caller stays alive for {@code lingerAfterTheWrite}, so an interrupt after the write shows.
   */
  private CompletableFuture<CallerWriteOutcome> callerWriteInTheBackground(
      Callable<Object> write, Duration lingerAfterTheWrite) throws InterruptedException {
    CompletableFuture<CallerWriteOutcome> outcome = new CompletableFuture<>();
    Thread caller =
        Thread.ofPlatform()
            .start(
                () -> {
                  String result = null;
                  String failure = null;
                  try {
                    result = (String) bound.writeOnCaller(write);
                  } catch (Throwable e) {
                    failure = e.getClass().getSimpleName();
                  }
                  callerWriteEnded.set(Instant.now());
                  boolean interrupted = Thread.interrupted();
                  try {
                    Thread.sleep(lingerAfterTheWrite);
                  } catch (InterruptedException e) {
                    interrupted = true;
                  }
                  outcome.complete(new CallerWriteOutcome(result, failure, interrupted));
                });
    awaitState(caller, Thread.State.WAITING);
    return outcome;
  }

  private static void awaitUninterruptibly(CountDownLatch latch) {
    boolean interrupted = false;
    while (latch.getCount() > 0) {
      try {
        latch.await();
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  private static Thread awaitSet(AtomicReference<Thread> thread) throws InterruptedException {
    while (thread.get() == null) {
      Thread.sleep(10);
    }
    return thread.get();
  }

  private Object waitForever() throws InterruptedException {
    neverReleased.await();
    return null;
  }

  private CompletableFuture<Throwable> writeInTheBackground() {
    CompletableFuture<Throwable> outcome = new CompletableFuture<>();
    Thread.ofPlatform()
        .name("terminated-writer")
        .start(
            () -> {
              try {
                bound.write(this::waitForever);
                outcome.complete(null);
              } catch (Throwable failure) {
                outcome.complete(failure);
              }
            });
    return outcome;
  }

  private static void awaitWaiting(CompletableFuture<Throwable> outcome)
      throws InterruptedException {
    Thread writer = null;
    while (writer == null) {
      writer =
          Thread.getAllStackTraces().keySet().stream()
              .filter(thread -> thread.getName().equals("terminated-writer"))
              .findFirst()
              .orElse(null);
      Thread.sleep(10);
    }
    while (!outcome.isDone()
        && writer.getState() != Thread.State.WAITING
        && writer.getState() != Thread.State.TIMED_WAITING) {
      Thread.sleep(10);
    }
  }

  private static void awaitState(Thread thread, Thread.State state) throws InterruptedException {
    Instant giveUp = Instant.now().plusSeconds(30);
    while (thread.getState() != state && Instant.now().isBefore(giveUp)) {
      Thread.sleep(10);
    }
    assertEquals(state, thread.getState());
  }
}
