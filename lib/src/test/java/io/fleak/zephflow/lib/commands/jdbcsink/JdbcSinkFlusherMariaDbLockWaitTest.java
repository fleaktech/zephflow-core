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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * The read timeout that bounds a MariaDB login does not bound later reads: a write that waits on a
 * lock longer than the login timeout still succeeds while the pipeline runs.
 */
@Testcontainers
class JdbcSinkFlusherMariaDbLockWaitTest {

  private static final Duration LOGIN_TIMEOUT = Duration.ofSeconds(2);
  private static final Duration LOCK_HELD_FOR = LOGIN_TIMEOUT.plusSeconds(3);
  private static final String PASSWORD = "app";

  @Container
  static final GenericContainer<?> MARIADB =
      new GenericContainer<>("mariadb:11.4")
          .withEnv("MARIADB_ROOT_PASSWORD", PASSWORD)
          .withEnv("MARIADB_DATABASE", "db")
          .withCommand("--sql-mode=ANSI_QUOTES")
          .withExposedPorts(3306)
          .waitingFor(Wait.forLogMessage(".*ready for connections.*", 2));

  record Written(String outcome, boolean outlastedTheLoginTimeout) {}

  @Test
  void aWriteWaitingOnALockLongerThanTheLoginTimeoutSucceeds() throws Exception {
    String jdbcUrl =
        "jdbc:mariadb://" + MARIADB.getHost() + ":" + MARIADB.getMappedPort(3306) + "/db";
    Connection lockHolder = DriverManager.getConnection(jdbcUrl, "root", PASSWORD);
    try (Statement statement = lockHolder.createStatement()) {
      statement.execute("CREATE TABLE IF NOT EXISTS events (id INT PRIMARY KEY)");
      lockHolder.setAutoCommit(false);
      statement.execute("INSERT INTO events (id) VALUES (1)");
    }
    Thread releaser =
        Thread.ofPlatform()
            .daemon()
            .start(
                () -> {
                  try (lockHolder) {
                    Thread.sleep(LOCK_HELD_FOR);
                    lockHolder.rollback();
                  } catch (InterruptedException | SQLException e) {
                    throw new IllegalStateException(e);
                  }
                });
    JdbcSinkFlusher flusher =
        new JdbcSinkFlusher(
            jdbcUrl,
            "root",
            PASSWORD,
            "events",
            null,
            JdbcSinkDto.WriteMode.INSERT,
            List.of(),
            LOGIN_TIMEOUT);
    long started = System.nanoTime();

    String outcome;
    try (flusher) {
      outcome = assertTimeoutPreemptively(Duration.ofSeconds(30), () -> write(flusher));
    } finally {
      releaser.join(Duration.ofSeconds(30));
    }

    assertEquals(
        new Written("written", true),
        new Written(
            outcome, Duration.ofNanos(System.nanoTime() - started).compareTo(LOCK_HELD_FOR) >= 0));
  }

  private static String write(JdbcSinkFlusher flusher) {
    SimpleSinkCommand.PreparedInputEvents<Map<String, Object>> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    events.add((RecordFleakData) FleakData.wrap(Map.of("id", 1)), Map.of("id", 1));
    try {
      flusher.flush(events, Map.of());
      return "written";
    } catch (Exception e) {
      return e.getClass().getSimpleName() + ": " + e.getMessage();
    }
  }
}
