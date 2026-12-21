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
package io.fleak.zephflow.lib.commands.kafkasource;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLSocketFactory;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.Test;

/** Test that connection failures cause exceptions and not hangs */
public class KafkaSourceConnectionFailureTest {

  @Test
  public void testExceptionThrown() throws InterruptedException {
    var consumerFactory = new KafkaConsumerClientFactory();
    var consumerProps = new Properties();
    consumerProps.put("key.deserializer", ByteArrayDeserializer.class.getName());
    consumerProps.put("value.deserializer", ByteArrayDeserializer.class.getName());
    consumerProps.put("group.id", "test");

    consumerProps.put("bootstrap.servers", "localhost:9091");
    var exception = new AtomicReference<Exception>();
    var monitor = consumerFactory.createAndStartHealthMonitor(consumerProps, 500, exception::set);
    try {
      Thread.sleep(3000);
      assertNotNull(exception.get());
    } finally {
      monitor.stop();
    }
  }

  @Test
  public void testNoExceptionThrown() throws IOException {
    InetSocketAddress endpoint = new InetSocketAddress("127.0.0.1", 1);
    try (var probe = SSLSocketFactory.getDefault().createSocket()) {
      assertThrows(ConnectException.class, () -> probe.connect(endpoint, 1000));
    }
    var consumerFactory = new KafkaConsumerClientFactory();
    var consumerProps = new Properties();
    consumerProps.put("bootstrap.servers", endpoint.getHostString() + ":" + endpoint.getPort());
    consumerProps.put("key.deserializer", ByteArrayDeserializer.class.getName());
    consumerProps.put("value.deserializer", ByteArrayDeserializer.class.getName());
    consumerProps.put("group.id", "test");
    var consumer = consumerFactory.createKafkaConsumer(consumerProps);
    try {
      consumer.subscribe(List.of("topic1"));
      // Match one KafkaSourceFetcher.fetch call. The monitor reports connection failures
      // separately.
      assertTrue(consumer.poll(Duration.ofSeconds(1)).isEmpty());
    } finally {
      consumer.close(Duration.ofSeconds(5));
    }
  }
}
