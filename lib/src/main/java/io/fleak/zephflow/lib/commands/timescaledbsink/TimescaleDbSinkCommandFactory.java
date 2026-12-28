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
package io.fleak.zephflow.lib.commands.timescaledbsink;

import io.fleak.zephflow.api.CommandFactory;
import io.fleak.zephflow.api.CommandType;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.SinkDeliveryContract;
import io.fleak.zephflow.lib.commands.JsonConfigParser;
import java.util.List;

public class TimescaleDbSinkCommandFactory extends CommandFactory {

  private final TimescaleHypertableInitializer hypertableInitializer;

  public TimescaleDbSinkCommandFactory() {
    this(new TimescaleHypertableInitializer());
  }

  public TimescaleDbSinkCommandFactory(TimescaleHypertableInitializer hypertableInitializer) {
    this.hypertableInitializer = hypertableInitializer;
  }

  @Override
  public OperatorCommand createCommand(String nodeId, JobContext jobContext) {
    JsonConfigParser<TimescaleDbSinkDto.Config> configParser =
        new JsonConfigParser<>(TimescaleDbSinkDto.Config.class);
    TimescaleDbSinkConfigValidator validator = new TimescaleDbSinkConfigValidator();
    return new TimescaleDbSinkCommand(
        nodeId, jobContext, configParser, validator, hypertableInitializer);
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
