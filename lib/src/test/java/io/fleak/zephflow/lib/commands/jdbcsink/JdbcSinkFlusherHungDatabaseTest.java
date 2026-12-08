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
import java.net.InetAddress;
import java.net.ServerSocket;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * A write to a database that stops answering fails within the flusher's timeout instead of blocking
 * its caller, such as a terminate that holds the pipeline lock, forever.
 */
@Testcontainers
class JdbcSinkFlusherHungDatabaseTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(2);
  private static final Duration LIMIT = Duration.ofSeconds(30);

  @Container
  static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

  @Test
  void aWriteBlockedByALockHeldElsewhereFailsWithinTheTimeout() throws Exception {
    try (Connection lockHolder =
            DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Statement statement = lockHolder.createStatement()) {
      statement.execute("CREATE TABLE IF NOT EXISTS events (id INT)");
      lockHolder.setAutoCommit(false);
      statement.execute("LOCK TABLE events IN ACCESS EXCLUSIVE MODE");
      JdbcSinkFlusher flusher =
          flusher(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());

      assertEquals(
          "BatchUpdateException", assertTimeoutPreemptively(LIMIT, () -> writeFailure(flusher)));
    }
  }

  @Test
  void aWriteToAServerThatNeverAnswersTheLoginFailsWithinTheTimeout() throws Exception {
    try (ServerSocket silentServer = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      JdbcSinkFlusher flusher =
          flusher(
              "jdbc:postgresql://127.0.0.1:" + silentServer.getLocalPort() + "/db", "app", "app");

      assertEquals("PSQLException", assertTimeoutPreemptively(LIMIT, () -> writeFailure(flusher)));
    }
  }

  private static JdbcSinkFlusher flusher(String jdbcUrl, String username, String password) {
    return new JdbcSinkFlusher(
        jdbcUrl,
        username,
        password,
        "events",
        null,
        JdbcSinkDto.WriteMode.INSERT,
        List.of(),
        TIMEOUT);
  }

  private static String writeFailure(JdbcSinkFlusher flusher) throws Exception {
    SimpleSinkCommand.PreparedInputEvents<Map<String, Object>> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    events.add((RecordFleakData) FleakData.wrap(Map.of("id", 1)), Map.of("id", 1));
    try (flusher) {
      flusher.flush(events, Map.of());
      return "written";
    } catch (SQLException e) {
      return e.getClass().getSimpleName();
    }
  }
}
