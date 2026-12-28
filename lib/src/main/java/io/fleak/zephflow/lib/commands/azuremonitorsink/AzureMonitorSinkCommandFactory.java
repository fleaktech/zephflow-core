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
package io.fleak.zephflow.lib.commands.azuremonitorsink;

import io.fleak.zephflow.api.CommandFactory;
import io.fleak.zephflow.api.CommandType;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.SinkDeliveryContract;
import io.fleak.zephflow.lib.commands.JsonConfigParser;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.List;
import java.util.function.Supplier;

public class AzureMonitorSinkCommandFactory extends CommandFactory {

  private final Supplier<HttpClient> httpClientSupplier;

  public AzureMonitorSinkCommandFactory() {
    this(() -> HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(30)).build());
  }

  /**
   * For tests only: the token and ingestion requests go through the clients {@code
   * httpClientSupplier} supplies, so a test can answer them with a local stand-in.
   */
  public AzureMonitorSinkCommandFactory(Supplier<HttpClient> httpClientSupplier) {
    this.httpClientSupplier = httpClientSupplier;
  }

  @Override
  public OperatorCommand createCommand(String nodeId, JobContext jobContext) {
    JsonConfigParser<AzureMonitorSinkDto.Config> configParser =
        new JsonConfigParser<>(AzureMonitorSinkDto.Config.class);
    AzureMonitorSinkConfigValidator validator = new AzureMonitorSinkConfigValidator();
    return new AzureMonitorSinkCommand(
        nodeId, jobContext, configParser, validator, httpClientSupplier);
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
