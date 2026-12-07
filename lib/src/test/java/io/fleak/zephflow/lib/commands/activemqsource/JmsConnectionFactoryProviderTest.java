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

import static io.fleak.zephflow.lib.TestUtils.causeChainMessages;
import static org.junit.jupiter.api.Assertions.*;

import jakarta.jms.ConnectionFactory;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.artemis.api.core.TransportConfiguration;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class JmsConnectionFactoryProviderTest {

  @ParameterizedTest
  @EnumSource(ActiveMqSourceDto.BrokerType.class)
  void malformedBrokerUrlStaysOutOfTheMessage(ActiveMqSourceDto.BrokerType brokerType) {
    ActiveMqSourceDto.Config config =
        ActiveMqSourceDto.Config.builder()
            .brokerType(brokerType)
            .brokerUrl("tcp://user:s3cr3t-sentinel@broker host:61616?a=%")
            .destination("orders")
            .build();

    IllegalArgumentException failure =
        assertThrows(
            IllegalArgumentException.class,
            () -> new JmsConnectionFactoryProvider().createConnectionFactory(config));

    assertEquals(
        List.of("brokerUrl is not a valid ActiveMQ broker URL"), causeChainMessages(failure));
  }

  record ClassicSettings(String brokerUrl, String userName, String password) {}

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "tcp://user:secret@broker:61616 | tcp://broker:61616",
        "failover:(tcp://user:secret@a:61616,tcp://b:61616)?jms.userName=app&jms.password=pw"
            + " | failover:(tcp://a:61616,tcp://b:61616)",
        "tcp://broker:61616?jms.userName=app&jms.password=pw | tcp://broker:61616",
        "tcp://us,er(x):secret@broker:61616 | tcp://broker:61616",
        "failover://(tcp://user:secret@broker:61616)?randomize=false"
            + " | failover://(tcp://broker:61616)?randomize=false",
      })
  void classicKeepsTheCredentialsTheLibraryReadsAndDropsTheUserInfoItIgnores(
      String brokerUrl, String expectedBrokerUrl) {
    ActiveMQConnectionFactory library = new ActiveMQConnectionFactory(brokerUrl);

    ActiveMQConnectionFactory provided =
        (ActiveMQConnectionFactory) createFactory(ActiveMqSourceDto.BrokerType.CLASSIC, brokerUrl);

    assertEquals(
        new ClassicSettings(expectedBrokerUrl, library.getUserName(), library.getPassword()),
        new ClassicSettings(
            provided.getBrokerURL(), provided.getUserName(), provided.getPassword()));
  }

  record ArtemisSettings(
      String user,
      String password,
      List<String> connectorNames,
      List<Map<String, Object>> connectorParams) {
    static ArtemisSettings of(
        org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory factory) {
      TransportConfiguration[] connectors =
          factory.getServerLocator().getStaticTransportConfigurations();
      return new ArtemisSettings(
          factory.getUser(),
          factory.getPassword(),
          Arrays.stream(connectors).map(TransportConfiguration::getName).toList(),
          Arrays.stream(connectors).map(TransportConfiguration::getParams).toList());
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "tcp://user:secret@broker:61616",
        "tcp://broker:61616?user=app&password=pa%2Bss+word",
        "(tcp://a:61616,tcp://b:61616)?ha=true&user=app;password=pw&sslEnabled=true"
            + "&keyStorePassword=ks&trustStorePassword=ts",
        "tcp://a:61616?sslEnabled=true&keyStorePassword=ks#tcp://b:61616?keyStorePassword=other",
        "tcp://broker:61616?socksHost=proxy&socksPassword=sp&password=pw",
        "(tcp://a:61616?keyStorePassword=inner,tcp://b:61616)?keyStorePassword=outer",
        "(tcp://a:61616,tcp://b:61616?keyStorePassword=inner)?keyStorePassword=outer&password=pw",
        "tcp://broker:61616?password=p%26password=other",
        "tcp://broker:61616?password=p%3Bpassword=other",
        "tcp://broker:61616?password=pw&password",
        "tcp://us,er(x):secret@broker:61616?password=pw",
        "tcp://broker:61616?password=old&%2570assword=current",
        "tcp://broker:61616?%70assword=pw",
      })
  void artemisConnectsWithTheCredentialsTheLibraryReadsFromTheUrl(String brokerUrl) {
    org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory library =
        new org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory(brokerUrl);

    org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory provided =
        (org.apache.activemq.artemis.jms.client.ActiveMQConnectionFactory)
            createFactory(ActiveMqSourceDto.BrokerType.ARTEMIS, brokerUrl);

    assertEquals(ArtemisSettings.of(library), ArtemisSettings.of(provided));
  }

  private static ConnectionFactory createFactory(
      ActiveMqSourceDto.BrokerType brokerType, String brokerUrl) {
    return new JmsConnectionFactoryProvider()
        .createConnectionFactory(
            ActiveMqSourceDto.Config.builder()
                .brokerType(brokerType)
                .brokerUrl(brokerUrl)
                .destination("orders")
                .build());
  }
}
