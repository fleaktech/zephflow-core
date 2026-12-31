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
package io.fleak.zephflow.lib.commands.kafkasink;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.lib.commands.JsonConfigParser;
import io.fleak.zephflow.lib.kafka.KafkaClientProperties;
import java.util.List;

public class KafkaSinkCommandFactory extends CommandFactory {
  private final KafkaProducerClientFactory kafkaProducerClientFactory;

  public KafkaSinkCommandFactory() {
    this(new KafkaProducerClientFactory());
  }

  public KafkaSinkCommandFactory(KafkaProducerClientFactory kafkaProducerClientFactory) {
    this.kafkaProducerClientFactory = kafkaProducerClientFactory;
  }

  @Override
  public OperatorCommand createCommand(String nodeId, JobContext jobContext) {
    JsonConfigParser<KafkaSinkDto.Config> configParser =
        new JsonConfigParser<>(KafkaSinkDto.Config.class);
    KafkaSinkConfigValidator validator = new KafkaSinkConfigValidator();
    return new KafkaSinkCommand(
        nodeId, jobContext, configParser, validator, kafkaProducerClientFactory);
  }

  @Override
  public CommandType commandType() {
    return CommandType.SINK;
  }

  @Override
  public List<SinkDeliveryContract> deliveryContracts() {
    var buffer = new SinkDeliveryContract.MemoryBuffer(KafkaClientProperties.PRODUCER_BUFFER_BYTES);
    return List.of(
        SinkDeliveryContract.atLeastOnce("io.fleak.zephflow.runner.KafkaSinkCrashTest")
            .inMode("WAIT_FOR_ACK (default)")
            .buffering(buffer),
        SinkDeliveryContract.bestEffort()
            .inMode("WAIT_FOR_ACK, acks=0 or 1 in properties")
            .buffering(buffer)
            .givingUpOn(
                "a record a broker accepts and then loses; with acks=0 also one it refuses or"
                    + " never receives"),
        SinkDeliveryContract.notYetVerified()
            .inMode("WAIT_FOR_ACK, storeAndForwardEnabled")
            .buffering(buffer)
            .storingAndForwarding(new KafkaSinkDto.Config().getLocalStoreMaxBytes())
            .givingUpOn(
                "an error Kafka does not retry, such as a refused login or topic; with acks=0 or 1"
                    + " in properties also a record a broker accepts and then loses, and with"
                    + " acks=0 one it refuses or never receives"),
        SinkDeliveryContract.bestEffort()
            .inMode("FIRE_AND_FORGET")
            .buffering(buffer)
            .givingUpOn(
                "any failed send, a record a broker accepts and then loses (acks=1 by default), or"
                    + " a record in memory when the worker crashes, or stops before it is sent"));
  }
}
