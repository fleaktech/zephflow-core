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
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;

/**
 * Captures the actual logging boundary, including attached exceptions, for bounded privacy tests.
 */
public final class BoundedLogCapture implements AutoCloseable {
  private final List<LogEvent> events = new CopyOnWriteArrayList<>();
  private final AbstractAppender appender =
      new AbstractAppender(
          "bounded-log-capture",
          null,
          PatternLayout.createDefaultLayout(),
          false,
          Property.EMPTY_ARRAY) {
        @Override
        public void append(LogEvent event) {
          events.add(event.toImmutable());
        }
      };
  private final Runnable detach;

  public BoundedLogCapture(Class<?> owner) {
    Logger logger = (Logger) LogManager.getLogger(owner);
    Level originalLevel = logger.getLevel();
    appender.start();
    logger.addAppender(appender);
    logger.setLevel(Level.DEBUG);
    detach =
        () -> {
          logger.removeAppender(appender);
          logger.setLevel(originalLevel);
        };
  }

  private BoundedLogCapture(LoggerContext context) {
    Configuration configuration = context.getConfiguration();
    LoggerConfig root = configuration.getRootLogger();
    List<LoggerConfig> loggerConfigs =
        Stream.concat(Stream.of(root), configuration.getLoggers().values().stream())
            .distinct()
            .toList();
    Map<LoggerConfig, Optional<Level>> originalLevels =
        loggerConfigs.stream()
            .collect(
                Collectors.toMap(
                    Function.identity(), config -> Optional.ofNullable(config.getExplicitLevel())));
    appender.start();
    for (LoggerConfig config : loggerConfigs) {
      config.setLevel(Level.ALL);
      if (config == root || !config.isAdditive()) {
        config.addAppender(appender, null, null);
      }
    }
    context.updateLoggers();
    detach =
        () -> {
          for (LoggerConfig config : loggerConfigs) {
            config.removeAppender(appender.getName());
            config.setLevel(originalLevels.get(config).orElse(null));
          }
          context.updateLoggers();
        };
  }

  /** Captures every logger at every level, third-party libraries included. */
  public static BoundedLogCapture everyLogger() {
    return new BoundedLogCapture((LoggerContext) LogManager.getContext(false));
  }

  public List<LogEvent> events() {
    return List.copyOf(events);
  }

  /** The messages, and the messages of their attached exceptions, that contain the text. */
  public List<String> linesContaining(String text) {
    return events.stream()
        .flatMap(
            event ->
                Stream.concat(
                    Stream.of(event.getMessage().getFormattedMessage()),
                    event.getThrown() == null
                        ? Stream.empty()
                        : causeChainMessages(event.getThrown()).stream()))
        .filter(line -> line != null && line.contains(text))
        .toList();
  }

  @Override
  public void close() {
    detach.run();
    appender.stop();
  }
}
