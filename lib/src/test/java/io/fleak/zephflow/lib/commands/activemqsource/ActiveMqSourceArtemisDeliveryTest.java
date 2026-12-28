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
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.commands.sink.BufferingSink;
import jakarta.jms.Connection;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** On Artemis, the source acknowledges each message on its own once the sinks deliver it. */
@Testcontainers
class ActiveMqSourceArtemisDeliveryTest {

  private static final int PORT = 61616;
  private static final String USER = "artemis";
  private static final String PASSWORD = "artemis";
  private static final List<String> BODIES = List.of("{\"id\":1}", "{\"id\":2}", "{\"id\":3}");

  @Container
  private static final GenericContainer<?> ARTEMIS =
      new GenericContainer<>("apache/artemis:2.53.0")
          .withEnv("ARTEMIS_USER", USER)
          .withEnv("ARTEMIS_PASSWORD", PASSWORD)
          .withExposedPorts(PORT)
          .waitingFor(Wait.forLogMessage(".*AMQ221007.*", 1));

  @Test
  void messagesTheSinkStillHoldsWhenTheSourceStopsAreWrittenAndNotDeliveredAgain()
      throws Exception {
    String queueName = "held-queue-" + System.nanoTime();
    send(queueName);
    BufferingSink sink = new BufferingSink();

    readAllThenStop(queueName, sink, false);

    assertEquals(List.of(3), sink.writtenBatchSizes());
    assertEquals(List.of(), receiveAll(queueName));
  }

  @Test
  void messagesTheSinkCannotWriteBeforeTheSourceStopsAreDeliveredAgain() throws Exception {
    String queueName = "unwritten-queue-" + System.nanoTime();
    send(queueName);
    BufferingSink sink = new BufferingSink();
    sink.giveUpWritesAfter(Duration.ZERO);

    readAllThenStop(queueName, sink, false);

    assertEquals(BODIES, receiveAll(queueName));
  }

  @Test
  void messagesTheSinkHasWrittenAreNotDeliveredAgain() throws Exception {
    String queueName = "written-queue-" + System.nanoTime();
    send(queueName);
    BufferingSink sink = new BufferingSink();

    readAllThenStop(queueName, sink, true);

    assertEquals(List.of(3), sink.writtenBatchSizes());
    assertEquals(List.of(), receiveAll(queueName));
  }

  private void readAllThenStop(String queueName, BufferingSink sink, boolean pauseFirst)
      throws Exception {
    ActiveMqSourceCommand command =
        new ActiveMqSourceCommandFactory().createCommand("my_node", TestUtils.JOB_CONTEXT);
    ActiveMqSourceDto.Config config =
        ActiveMqSourceDto.Config.builder()
            .brokerUrl(brokerUrl() + "?user=" + USER + "&password=" + PASSWORD)
            .brokerType(ActiveMqSourceDto.BrokerType.ARTEMIS)
            .destination(queueName)
            .destinationType(ActiveMqSourceDto.DestinationType.QUEUE)
            .decoding(Decodings.uncompressed(Decodings.JSON_OBJECT))
            .build();
    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));
    command.initialize(new MetricClientProvider.NoopMetricClientProvider());
    Thread loop = new Thread(() -> command.execute("test_user", sink));
    loop.start();
    try {
      awaitTrue(() -> sink.acceptedBatches() == BODIES.size());
      if (pauseFirst) {
        command.requestPause();
        awaitTrue(command::isPaused);
      }
    } finally {
      command.requestStop();
      loop.join(TimeUnit.SECONDS.toMillis(10));
      sink.close();
    }
  }

  private static String brokerUrl() {
    return "tcp://" + ARTEMIS.getHost() + ":" + ARTEMIS.getMappedPort(PORT);
  }

  private static void send(String queueName) throws Exception {
    try (ActiveMQConnectionFactory factory =
            new ActiveMQConnectionFactory(brokerUrl(), USER, PASSWORD);
        Connection connection = factory.createConnection();
        Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE)) {
      MessageProducer producer = session.createProducer(session.createQueue(queueName));
      for (String body : BODIES) {
        producer.send(session.createTextMessage(body));
      }
    }
  }

  private static List<String> receiveAll(String queueName) throws Exception {
    List<String> bodies = new ArrayList<>();
    try (ActiveMQConnectionFactory factory =
            new ActiveMQConnectionFactory(brokerUrl(), USER, PASSWORD);
        Connection connection = factory.createConnection();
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
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "timed out");
      Thread.sleep(10);
    }
  }
}
