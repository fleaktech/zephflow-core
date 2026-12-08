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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.api.SourceCommand;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class ShutdownFlushHookTest {

  private final SourceCommand source = mock(SourceCommand.class);
  private final NoSourceDagRunner runner = mock(NoSourceDagRunner.class);
  private final ShutdownFlushHook hook =
      new ShutdownFlushHook(source, runner, Duration.ofMillis(200));

  record Preparation(List<String> calls, boolean deadlineNineSecondsAfterSigterm) {}

  @Test
  void preparesTheRunnerForTerminationAtOnceWithADeadlineBeforeGridKillsTheProcess() {
    List<String> calls = new CopyOnWriteArrayList<>();
    AtomicReference<Instant> deadline = new AtomicReference<>();
    doAnswer(
            invocation -> {
              calls.add("prepareForTermination");
              deadline.set(invocation.getArgument(0));
              return null;
            })
        .when(runner)
        .prepareForTermination(any());
    when(source.requestStop())
        .thenAnswer(
            invocation -> {
              calls.add("requestStop");
              return true;
            });

    Instant sigterm = Instant.now();
    hook.stopAndFlush();
    Instant flushed = Instant.now();

    assertEquals(
        new Preparation(List.of("prepareForTermination", "requestStop"), true),
        new Preparation(
            calls,
            deadline.get() != null
                && !deadline.get().isBefore(sigterm.plusSeconds(9))
                && !deadline.get().isAfter(flushed.plusSeconds(9))));
  }

  @Test
  void stoppedPipeline_flushesOnItsOwnThread() {
    when(source.requestStop())
        .thenAnswer(
            invocation -> {
              hook.pipelineFinished();
              return true;
            });

    hook.stopAndFlush();

    verify(runner, never()).terminate();
  }

  @Test
  void pipelineNotStoppingInTime_isFlushedByTheHook() {
    when(source.requestStop()).thenReturn(true);

    hook.stopAndFlush();

    verify(runner).terminate();
  }

  @Test
  void unstoppableSource_isFlushedByTheHookWithoutWaiting() {
    when(source.requestStop()).thenReturn(false);
    ShutdownFlushHook slowHook = new ShutdownFlushHook(source, runner, Duration.ofHours(1));

    slowHook.stopAndFlush();

    verify(runner).terminate();
  }

  @Test
  void sourceFailingToStop_isFlushedByTheHook() {
    when(source.requestStop()).thenThrow(new IllegalStateException("closed"));

    hook.stopAndFlush();

    verify(runner).terminate();
  }

  @Test
  void interruptedWait_isFlushedByTheHookAndKeepsTheInterrupt() {
    when(source.requestStop()).thenReturn(true);
    Thread.currentThread().interrupt();

    hook.stopAndFlush();

    assertTrue(Thread.interrupted());
    verify(runner).terminate();
  }

  @Test
  void install_registersTheHookAndFinishingRemovesIt() {
    Runtime runtime = mock(Runtime.class);
    ShutdownFlushHook installedHook =
        new ShutdownFlushHook(source, runner, Duration.ofMillis(200), runtime);

    installedHook.install();
    installedHook.pipelineFinished();

    verify(runtime).addShutdownHook(any(Thread.class));
    verify(runtime).removeShutdownHook(any(Thread.class));
  }

  @Test
  void pipelineFinishingDuringShutdown_letsTheRunningHookReturn() {
    Runtime runtime = mock(Runtime.class);
    when(runtime.removeShutdownHook(any(Thread.class)))
        .thenThrow(new IllegalStateException("Shutdown in progress"));
    ShutdownFlushHook runningHook =
        new ShutdownFlushHook(source, runner, Duration.ofMillis(200), runtime);

    runningHook.pipelineFinished();
    runningHook.stopAndFlush();

    verify(source, never()).requestStop();
    verify(runner, never()).terminate();
  }

  @Test
  void finishedPipeline_isLeftAlone() {
    hook.pipelineFinished();

    hook.stopAndFlush();

    verify(source, never()).requestStop();
    verify(runner, never()).terminate();
  }
}
