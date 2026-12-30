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
package io.fleak.zephflow.lib.commands.splunkhecsink;

import io.fleak.zephflow.api.CommandFactory;
import io.fleak.zephflow.api.CommandType;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.SinkDeliveryContract;
import io.fleak.zephflow.lib.commands.JsonConfigParser;
import java.util.List;

public class SplunkHecSinkCommandFactory extends CommandFactory {

  @Override
  public OperatorCommand createCommand(String nodeId, JobContext jobContext) {
    return new SplunkHecSinkCommand(
        nodeId,
        jobContext,
        new JsonConfigParser<>(SplunkHecSinkDto.Config.class),
        new SplunkHecSinkConfigValidator());
  }

  @Override
  public CommandType commandType() {
    return CommandType.SINK;
  }

  @Override
  public List<SinkDeliveryContract> deliveryContracts() {
    SplunkHecSinkDto.Config defaults = new SplunkHecSinkDto.Config();
    SinkDeliveryContract contract =
        SinkDeliveryContract.notYetVerified()
            .buffering(defaults.getBatchSize(), defaults.getFlushIntervalMillis());
    return List.of(
        contract
            .inMode("default")
            .givingUpOn(
                "a refusal other than 429 or 5xx that is not about one record or the batch's size,"
                    + " such as a refused token (401, 403), a wrong URL (404) or a refused index"
                    + " (400)"),
        contract
            .inMode("storeAndForwardEnabled")
            .storingAndForwarding(defaults.getLocalStoreMaxBytes())
            .givingUpOn(
                "a refused data channel (400 with code 10 or 11), or an index the record itself"
                    + " sets"));
  }
}
