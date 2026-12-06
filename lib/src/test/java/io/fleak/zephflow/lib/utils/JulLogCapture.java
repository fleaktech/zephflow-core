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
package io.fleak.zephflow.lib.utils;

import static io.fleak.zephflow.lib.TestUtils.causeChainMessages;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import java.util.stream.Stream;

/**
 * Captures every java.util.logging logger at every level, for libraries that log through it rather
 * than through log4j.
 */
public final class JulLogCapture extends Handler implements AutoCloseable {
  private final Logger rootLogger = Logger.getLogger("");
  private final Level originalLevel = rootLogger.getLevel();
  private final SimpleFormatter formatter = new SimpleFormatter();
  private final List<LogRecord> records = new CopyOnWriteArrayList<>();

  public JulLogCapture() {
    setLevel(Level.ALL);
    rootLogger.setLevel(Level.FINEST);
    rootLogger.addHandler(this);
  }

  /** The messages, and the messages of their attached exceptions, that contain the text. */
  public List<String> linesContaining(String text) {
    return records.stream()
        .flatMap(
            record ->
                Stream.concat(
                    Stream.of(formatter.formatMessage(record)),
                    record.getThrown() == null
                        ? Stream.empty()
                        : causeChainMessages(record.getThrown()).stream()))
        .filter(line -> line != null && line.contains(text))
        .toList();
  }

  @Override
  public void publish(LogRecord record) {
    records.add(record);
  }

  @Override
  public void flush() {}

  @Override
  public void close() {
    rootLogger.removeHandler(this);
    rootLogger.setLevel(originalLevel);
  }
}
