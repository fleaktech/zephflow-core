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
package io.fleak.zephflow.lib.commands.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.api.CommandFactory;
import io.fleak.zephflow.api.CommandType;
import io.fleak.zephflow.api.SinkDeliveryContract;
import io.fleak.zephflow.lib.commands.OperatorCommandRegistry;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SinkDeliveryContractTest {

  private static final Map<String, CommandFactory> COMMANDS =
      OperatorCommandRegistry.OPERATOR_COMMANDS;
  private static final Path TABLE = Path.of("../docs/sink-delivery.md");

  @Test
  void everySinkDeclaresItsDelivery() {
    assertEquals(List.of(), SinkDeliveryTable.undeclared(COMMANDS));
  }

  @Test
  void aSinkWithoutADeclarationIsReported() {
    Map<String, CommandFactory> commands = new HashMap<>(COMMANDS);
    commands.put("newsink", undeclared(CommandType.SINK));
    commands.put("newsource", undeclared(CommandType.SOURCE));

    assertEquals(List.of("newsink"), SinkDeliveryTable.undeclared(commands));
  }

  @Test
  void atLeastOnceNeedsACrashTestAndNoKnownGap() {
    assertThrows(IllegalArgumentException.class, () -> SinkDeliveryContract.atLeastOnce(" "));
    assertThrows(
        IllegalArgumentException.class,
        () -> SinkDeliveryContract.atLeastOnce("SomeCrashTest").givingUpOn("a refused token"));
  }

  @Test
  void theCheckedInTableMatchesTheDeclarations() throws Exception {
    String table = SinkDeliveryTable.markdown(COMMANDS);
    if (Boolean.getBoolean("sinkDelivery.update")) {
      Files.writeString(TABLE, page(table));
    }
    assertEquals(page(table), Files.readString(TABLE));
  }

  private static CommandFactory undeclared(CommandType type) {
    CommandFactory factory = mock();
    when(factory.commandType()).thenReturn(type);
    when(factory.deliveryContracts()).thenCallRealMethod();
    return factory;
  }

  private static String page(String table) {
    return """
        # Sink delivery

        Generated from the declaration next to each sink. To update it, run
        `./gradlew :lib:test --tests '*SinkDeliveryContractTest' -DsinkDelivery.update=true`.

        A job that sets `SINK_SPILL_AFTER_MS` gives every sink without store-and-forward a local disk
        queue; this table describes sinks without it.

        """
        + table;
  }
}
