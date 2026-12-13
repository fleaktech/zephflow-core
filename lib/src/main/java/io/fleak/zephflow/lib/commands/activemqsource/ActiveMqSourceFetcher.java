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
package io.fleak.zephflow.lib.commands.activemqsource;

import io.fleak.zephflow.lib.commands.source.CommitStrategy;
import io.fleak.zephflow.lib.commands.source.FetchProgress;
import io.fleak.zephflow.lib.commands.source.Fetcher;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import jakarta.jms.*;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Reads from a session that acknowledges each message on its own, so a message is acknowledged only
 * once the sinks have delivered it, whatever was received after it. The broker delivers again the
 * messages left unacknowledged when the session closes.
 */
@Slf4j
@RequiredArgsConstructor
public final class ActiveMqSourceFetcher implements Fetcher<SerializedEvent> {

  private final Connection connection;
  private final Session session;
  private final MessageConsumer consumer;
  private final long receiveTimeoutMs;
  private final int maxBatchSize;
  private final CommitStrategy commitStrategy;

  private final FetchProgress<Message> progress = new FetchProgress<>();
  private final List<Message> pending = new ArrayList<>();

  @Override
  public List<SerializedEvent> fetch() {
    List<SerializedEvent> events = new ArrayList<>();
    List<Message> received = new ArrayList<>();
    try {
      // Block on first receive to wait for messages
      Message message = consumer.receive(receiveTimeoutMs);
      while (message != null) {
        received.add(message);
        events.add(new SerializedEvent(null, extractBody(message), null));
        if (events.size() >= maxBatchSize) {
          break;
        }
        // Drain remaining available messages without blocking
        message = consumer.receiveNoWait();
      }
    } catch (JMSException e) {
      log.error("Error fetching from ActiveMQ", e);
    }
    log.debug("Fetched {} messages from ActiveMQ", events.size());
    if (commitStrategy.getCommitMode() == CommitStrategy.CommitMode.NONE) {
      return events;
    }
    pending.addAll(progress.next(received.subList(0, events.size())));
    // A message whose body could not be read is acknowledged with the next position, unread
    pending.addAll(received.subList(events.size(), received.size()));
    return events;
  }

  @Override
  public Committer committer() {
    return new PositionCommitter() {
      @Override
      public void commit() throws IOException {
        pending.addAll(progress.rest());
        acknowledge(takePending());
      }

      @Override
      public Position positionThrough(int handledRecords) {
        pending.addAll(progress.through(handledRecords));
        List<Message> handled = takePending();
        return () -> acknowledge(handled);
      }
    };
  }

  private List<Message> takePending() {
    List<Message> taken = List.copyOf(pending);
    pending.clear();
    return taken;
  }

  private static void acknowledge(List<Message> messages) throws IOException {
    IOException failure = null;
    for (Message message : messages) {
      try {
        message.acknowledge();
      } catch (JMSException e) {
        if (failure == null) {
          failure = new IOException("Failed to acknowledge JMS messages", e);
        } else {
          failure.addSuppressed(e);
        }
      }
    }
    if (failure != null) {
      throw failure;
    }
  }

  @Override
  public CommitStrategy commitStrategy() {
    return commitStrategy;
  }

  @Override
  public void close() throws IOException {
    closeQuietly(consumer);
    closeQuietly(session);
    closeQuietly(connection);
  }

  private byte[] extractBody(Message message) throws JMSException {
    if (message instanceof BytesMessage bm) {
      byte[] body = new byte[(int) bm.getBodyLength()];
      bm.readBytes(body);
      return body;
    } else if (message instanceof TextMessage tm) {
      return tm.getText().getBytes(StandardCharsets.UTF_8);
    }
    throw new JMSException("Unsupported message type: " + message.getClass().getName());
  }

  static void closeQuietly(AutoCloseable closeable) {
    if (closeable != null) {
      try {
        closeable.close();
      } catch (Exception e) {
        log.warn("Failed to close JMS resource", e);
      }
    }
  }
}
