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
package io.fleak.zephflow.lib.commands.jdbcsink;

import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;

abstract class JdbcSinkFlusherDeadlineTestSupport {
  static final String LOGIN_DEADLINE_FAILURE =
      "SQLTimeoutException: JDBC login did not finish by the termination deadline";
  static final Duration TIMEOUT = Duration.ofSeconds(2);
  static final Duration SHORT_TIMEOUT = Duration.ofMillis(300);
  static final Duration LIMIT = Duration.ofSeconds(30);
  // Pull request builds run these tests while they download images, which slows them by seconds
  static final Duration SLACK = Duration.ofSeconds(10);
  static final String DEADLINE_FAILURE =
      "SQLTimeoutException: JDBC write did not finish within PT2S; the connection was aborted";
  static final String SHORT_DEADLINE_FAILURE =
      "SQLTimeoutException: JDBC write did not finish within PT0.3S; the connection was aborted";

  @Container
  static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

  record Failure(String failure, boolean failedAtTheDeadline) {}

  record InFlight(String failure, boolean endedSoonAfterTheDeadline) {}

  /** Starts termination with a deadline {@link #TIMEOUT} away and waits for the write to end. */
  static InFlight terminateWhileInFlight(JdbcSinkFlusher flusher, Future<String> write)
      throws Exception {
    long started = System.nanoTime();
    flusher.prepareForTermination(Instant.now().plus(TIMEOUT));
    String failure;
    try {
      failure = write.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
    } catch (TimeoutException e) {
      failure = "still running";
    }
    return new InFlight(
        failure, Duration.ofNanos(System.nanoTime() - started).compareTo(TIMEOUT.plus(SLACK)) < 0);
  }

  static Map<String, Object> row(String id) {
    return Map.of("id", id);
  }

  static JdbcSinkFlusher flusher(String jdbcUrl, Duration timeout) {
    return new JdbcSinkFlusher(
        jdbcUrl,
        POSTGRES.getUsername(),
        POSTGRES.getPassword(),
        "events",
        null,
        JdbcSinkDto.WriteMode.INSERT,
        List.of(),
        timeout);
  }

  static JdbcSinkFlusher terminatingFlusher(String jdbcUrl, Duration timeout) {
    JdbcSinkFlusher flusher = flusher(jdbcUrl, timeout);
    flusher.prepareForTermination(Instant.now().plus(LIMIT));
    return flusher;
  }

  static Failure timedWrite(JdbcSinkFlusher flusher, Map<String, Object> row, Duration deadline)
      throws IOException {
    long started = System.nanoTime();
    try (flusher) {
      String failure = write(flusher, row);
      Duration waited = Duration.ofNanos(System.nanoTime() - started);
      return new Failure(
          failure, waited.compareTo(deadline) >= 0 && waited.compareTo(deadline.plus(SLACK)) < 0);
    }
  }

  static String write(JdbcSinkFlusher flusher, Map<String, Object> row) {
    SimpleSinkCommand.PreparedInputEvents<Map<String, Object>> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    events.add((RecordFleakData) FleakData.wrap(Map.of("id", 1)), row);
    try {
      flusher.flush(events, Map.of());
      return "written";
    } catch (Exception e) {
      return e.getClass().getSimpleName() + ": " + e.getMessage();
    }
  }
}
