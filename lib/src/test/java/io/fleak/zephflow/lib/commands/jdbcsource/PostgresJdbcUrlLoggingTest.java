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
package io.fleak.zephflow.lib.commands.jdbcsource;

import static org.junit.jupiter.api.Assertions.*;

import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.jdbcsink.JdbcSinkDto;
import io.fleak.zephflow.lib.commands.jdbcsink.JdbcSinkFlusher;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.timescaledbsink.TimescaleHypertableInitializer;
import io.fleak.zephflow.lib.utils.BoundedLogCapture;
import io.fleak.zephflow.lib.utils.JulLogCapture;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** PgJDBC logs the URL it is given at FINE, so a password in its query must not reach it. */
class PostgresJdbcUrlLoggingTest {

  private static final String JDBC_URL =
      "jdbc:postgresql://127.0.0.1:1/db?user=app&password=s3cr3t-sentinel"
          + "&sslpassword=s3cr3t-sentinel";

  @ParameterizedTest
  @ValueSource(strings = {"source", "sink", "timescale"})
  void aFailedConnectionLogsNoPasswordFromTheUrl(String caller) {
    try (BoundedLogCapture logs = BoundedLogCapture.everyLogger();
        JulLogCapture julLogs = new JulLogCapture()) {
      connect(caller);

      assertEquals(
          List.of(),
          Stream.concat(
                  logs.linesContaining("s3cr3t-sentinel").stream(),
                  julLogs.linesContaining("s3cr3t-sentinel").stream())
              .toList());
    }
  }

  private static void connect(String caller) {
    switch (caller) {
      case "source" -> {
        JdbcSourceFetcher fetcher =
            new JdbcSourceFetcher(JDBC_URL, null, null, "SELECT 1", null, 10, 0);
        assertEquals(List.of(), fetcher.fetch());
      }
      case "sink" -> {
        JdbcSinkFlusher flusher =
            new JdbcSinkFlusher(
                JDBC_URL, null, null, "events", null, JdbcSinkDto.WriteMode.INSERT, List.of());
        SimpleSinkCommand.PreparedInputEvents<Map<String, Object>> events =
            new SimpleSinkCommand.PreparedInputEvents<>();
        events.add((RecordFleakData) FleakData.wrap(Map.of("id", 1)), Map.of("id", 1));
        assertThrows(Exception.class, () -> flusher.flush(events, Map.of()));
      }
      case "timescale" ->
          assertThrows(
              RuntimeException.class,
              () ->
                  new TimescaleHypertableInitializer()
                      .ensureHypertable(JDBC_URL, null, null, "events", "time"));
      default -> fail(caller);
    }
  }
}
