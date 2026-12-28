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
package io.fleak.zephflow.lib.commands.influxdbsink;

import io.fleak.zephflow.api.CommandFactory;
import io.fleak.zephflow.api.CommandType;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.SinkDeliveryContract;
import io.fleak.zephflow.lib.commands.JsonConfigParser;
import java.util.List;

/** Creates {@link InfluxDbSinkCommand} instances. */
public class InfluxDbSinkCommandFactory extends CommandFactory {

  private final InfluxDbClientProvider clientProvider;

  public InfluxDbSinkCommandFactory() {
    this(new InfluxDbClientProvider());
  }

  public InfluxDbSinkCommandFactory(InfluxDbClientProvider clientProvider) {
    this.clientProvider = clientProvider;
  }

  @Override
  public OperatorCommand createCommand(String nodeId, JobContext jobContext) {
    JsonConfigParser<InfluxDbSinkDto.Config> configParser =
        new JsonConfigParser<>(InfluxDbSinkDto.Config.class);
    InfluxDbSinkConfigValidator validator = new InfluxDbSinkConfigValidator();
    return new InfluxDbSinkCommand(nodeId, jobContext, configParser, validator, clientProvider);
  }

  @Override
  public CommandType commandType() {
    return CommandType.SINK;
  }

  @Override
  public List<SinkDeliveryContract> deliveryContracts() {
    return List.of(SinkDeliveryContract.notYetVerified());
  }
}
