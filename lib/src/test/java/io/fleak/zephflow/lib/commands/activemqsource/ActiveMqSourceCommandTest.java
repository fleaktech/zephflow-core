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

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.commands.sink.BufferingSink;
import jakarta.jms.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;
import lombok.Getter;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
public class ActiveMqSourceCommandTest {

  private static final int ACTIVEMQ_PORT = 61616;

  @Container
  private static final GenericContainer<?> ACTIVEMQ_CONTAINER =
      new GenericContainer<>("apache/activemq-classic:5.18.6").withExposedPorts(ACTIVEMQ_PORT);

  private static String brokerUrl;

  @BeforeAll
  static void setup() {
    brokerUrl =
        "tcp://"
            + ACTIVEMQ_CONTAINER.getHost()
            + ":"
            + ACTIVEMQ_CONTAINER.getMappedPort(ACTIVEMQ_PORT);
  }

  @AfterAll
  static void tearDown() {
    if (ACTIVEMQ_CONTAINER.isRunning()) {
      ACTIVEMQ_CONTAINER.stop();
    }
  }

  // Send 3 JSON messages to a queue before starting the consumer.
  // Verify the consumer reads all 3 messages with correct content.
  // Queue messages are persisted, so the consumer sees them even though it starts after send.
  @Test
  public void testReadFromQueue() throws Exception {
    String queueName = "test-queue-" + System.currentTimeMillis();

    sendMessages(queueName, false);

    ActiveMqSourceCommandFactory factory = new ActiveMqSourceCommandFactory();
    ActiveMqSourceCommand command = factory.createCommand("my_node", TestUtils.JOB_CONTEXT);

    ActiveMqSourceDto.Config config =
        ActiveMqSourceDto.Config.builder()
            .brokerUrl(brokerUrl)
            .brokerType(ActiveMqSourceDto.BrokerType.CLASSIC)
            .destination(queueName)
            .destinationType(ActiveMqSourceDto.DestinationType.QUEUE)
            .decoding(Decodings.uncompressed(Decodings.JSON_OBJECT))
            .build();

    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));

    var events = receiveThree(command, null);
    assertEquals(1L, events.get(0).unwrap().get("id"));
    assertEquals("test1", events.get(0).unwrap().get("value"));
    assertEquals(2L, events.get(1).unwrap().get("id"));
    assertEquals(3L, events.get(2).unwrap().get("id"));
  }

  // Start a durable topic subscriber first, then send 3 messages to the topic.
  // Verify the subscriber receives all 3 messages.
  // Messages must be sent after subscription is established, since topics only deliver
  // to active subscribers (unlike queues which persist unconsumed messages).
  @Test
  public void testReadFromTopic() throws Exception {
    String topicName = "test-topic-" + System.currentTimeMillis();
    String clientId = "test-client-" + System.currentTimeMillis();
    String subscriptionName = "test-sub";

    // First create the durable subscription by starting the consumer
    ActiveMqSourceCommandFactory factory = new ActiveMqSourceCommandFactory();
    ActiveMqSourceCommand command = factory.createCommand("my_node", TestUtils.JOB_CONTEXT);

    ActiveMqSourceDto.Config config =
        ActiveMqSourceDto.Config.builder()
            .brokerUrl(brokerUrl)
            .brokerType(ActiveMqSourceDto.BrokerType.CLASSIC)
            .destination(topicName)
            .destinationType(ActiveMqSourceDto.DestinationType.TOPIC)
            .decoding(Decodings.uncompressed(Decodings.JSON_OBJECT))
            .clientId(clientId)
            .subscriptionName(subscriptionName)
            .build();

    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));

    receiveThree(command, topicName);
  }

  private List<RecordFleakData> receiveThree(ActiveMqSourceCommand command, String topic)
      throws Exception {
    var ready = new CompletableFuture<Void>();
    var acceptor = new TestSourceEventAcceptor();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    var worker =
        CompletableFuture.runAsync(
            () -> {
              command.initialize(new MetricClientProvider.NoopMetricClientProvider());
              ready.complete(null);
              command.execute("test_user", acceptor);
            },
            executor);
    try {
      CompletableFuture.anyOf(ready, worker).get(10, TimeUnit.SECONDS);
      assertFalse(worker.isDone(), "Consumer exited during initialization");
      if (topic != null) sendMessages(topic, true);
      awaitTrue(() -> acceptor.getReceivedEvents().size() >= 3 || worker.isDone());
      assertFalse(worker.isDone(), "Consumer stopped before shutdown was requested");
    } finally {
      command.requestStop();
      try {
        worker.get(10, TimeUnit.SECONDS);
      } finally {
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS), "Consumer did not stop");
      }
    }
    assertEquals(3, acceptor.getReceivedEvents().size());
    return acceptor.getReceivedEvents();
  }

  @Test
  void messagesTheSinkStillHoldsWhenTheSourceStopsAreWrittenAndNotDeliveredAgain()
      throws Exception {
    String queueName = "held-queue-" + System.currentTimeMillis();
    sendMessages(queueName, false);
    BufferingSink sink = new BufferingSink();
    ActiveMqSourceCommand command = queueSource(queueName);
    Thread loop = new Thread(() -> command.execute("test_user", sink));
    loop.start();
    try {
      awaitTrue(() -> sink.acceptedBatches() == 3);
    } finally {
      command.requestStop();
      loop.join(TimeUnit.SECONDS.toMillis(10));
      sink.close();
    }

    assertEquals(List.of(3), sink.writtenBatchSizes());
    assertEquals(List.of(), receiveAll(queueName));
  }

  @Test
  void messagesTheSinkCannotWriteBeforeTheSourceStopsAreDeliveredAgain() throws Exception {
    String queueName = "unwritten-queue-" + System.currentTimeMillis();
    sendMessages(queueName, false);
    BufferingSink sink = new BufferingSink();
    sink.giveUpWritesAfter(Duration.ZERO);
    ActiveMqSourceCommand command = queueSource(queueName);
    Thread loop = new Thread(() -> command.execute("test_user", sink));
    loop.start();
    try {
      awaitTrue(() -> sink.acceptedBatches() == 3);
    } finally {
      command.requestStop();
      loop.join(TimeUnit.SECONDS.toMillis(10));
      sink.close();
    }

    assertEquals(
        List.of(
            "{\"id\":1,\"value\":\"test1\"}",
            "{\"id\":2,\"value\":\"test2\"}",
            "{\"id\":3,\"value\":\"test3\"}"),
        receiveAll(queueName));
  }

  @Test
  void messagesTheSinkHasWrittenAreNotDeliveredAgain() throws Exception {
    String queueName = "written-queue-" + System.currentTimeMillis();
    sendMessages(queueName, false);
    BufferingSink sink = new BufferingSink();
    ActiveMqSourceCommand command = queueSource(queueName);
    Thread loop = new Thread(() -> command.execute("test_user", sink));
    loop.start();
    try {
      awaitTrue(() -> sink.acceptedBatches() == 3);
      command.requestPause();
      awaitTrue(command::isPaused);
    } finally {
      command.requestStop();
      loop.join(TimeUnit.SECONDS.toMillis(10));
      sink.close();
    }

    assertEquals(List.of(3), sink.writtenBatchSizes());
    assertEquals(List.of(), receiveAll(queueName));
  }

  private ActiveMqSourceCommand queueSource(String queueName) {
    ActiveMqSourceCommand command =
        new ActiveMqSourceCommandFactory().createCommand("my_node", TestUtils.JOB_CONTEXT);
    ActiveMqSourceDto.Config config =
        ActiveMqSourceDto.Config.builder()
            .brokerUrl(brokerUrl)
            .brokerType(ActiveMqSourceDto.BrokerType.CLASSIC)
            .destination(queueName)
            .destinationType(ActiveMqSourceDto.DestinationType.QUEUE)
            .decoding(Decodings.uncompressed(Decodings.JSON_OBJECT))
            .build();
    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));
    command.initialize(new MetricClientProvider.NoopMetricClientProvider());
    return command;
  }

  private List<String> receiveAll(String queueName) throws Exception {
    List<String> bodies = new ArrayList<>();
    ActiveMQConnectionFactory cf = new ActiveMQConnectionFactory(brokerUrl);
    try (Connection connection = cf.createConnection();
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE)) {
      connection.start();
      MessageConsumer consumer = session.createConsumer(session.createQueue(queueName));
      Message message;
      while ((message = consumer.receive(2000)) != null) {
        bodies.add(((TextMessage) message).getText());
      }
    }
    return bodies;
  }

  private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out");
      Thread.sleep(10);
    }
  }

  private void sendMessages(String destinationName, boolean isTopic) throws Exception {
    ActiveMQConnectionFactory cf = new ActiveMQConnectionFactory(brokerUrl);
    try (Connection connection = cf.createConnection();
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE)) {
      connection.start();

      Destination destination =
          isTopic ? session.createTopic(destinationName) : session.createQueue(destinationName);
      MessageProducer producer = session.createProducer(destination);

      String[] messages = {
        "{\"id\":1,\"value\":\"test1\"}",
        "{\"id\":2,\"value\":\"test2\"}",
        "{\"id\":3,\"value\":\"test3\"}"
      };

      for (String msg : messages) {
        producer.send(session.createTextMessage(msg));
      }
      producer.close();
    }
  }

  @Getter
  public static class TestSourceEventAcceptor implements SourceEventAcceptor {
    private final List<RecordFleakData> receivedEvents =
        Collections.synchronizedList(new ArrayList<>());

    @Override
    public void terminate() {}

    @Override
    public void accept(List<RecordFleakData> recordFleakData) {
      receivedEvents.addAll(recordFleakData);
    }
  }
}
