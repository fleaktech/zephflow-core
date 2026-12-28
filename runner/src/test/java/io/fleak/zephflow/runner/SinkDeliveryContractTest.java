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
package io.fleak.zephflow.runner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fleak.zephflow.api.CommandFactory;
import io.fleak.zephflow.api.CommandType;
import io.fleak.zephflow.api.SinkDeliveryContract;
import io.fleak.zephflow.api.SinkDeliveryContract.Guarantee;
import io.fleak.zephflow.lib.commands.OperatorCommandRegistry;
import io.fleak.zephflow.lib.commands.sink.SinkDeliveryTable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Disabled;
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
    commands.put("newsink", SigtermFlushTest.factory(CommandType.SINK, id -> null));
    commands.put("newsource", SigtermFlushTest.factory(CommandType.SOURCE, id -> null));

    assertEquals(List.of("newsink"), SinkDeliveryTable.undeclared(commands));
  }

  @Test
  void everyAtLeastOnceSinkNamesACrashTestThatRuns() throws Exception {
    for (CommandFactory factory : COMMANDS.values()) {
      for (SinkDeliveryContract contract : factory.deliveryContracts()) {
        if (contract.guarantee() == Guarantee.AT_LEAST_ONCE) {
          Class<?> crashTest = Class.forName(contract.crashTest());
          assertFalse(crashTest.isAnnotationPresent(Disabled.class));
          assertEquals(SinkCrashTestSupport.class, crashTest.getSuperclass());
          assertTrue(
              Arrays.stream(crashTest.getDeclaredMethods())
                  .anyMatch(
                      method ->
                          method.isAnnotationPresent(Test.class)
                              && !method.isAnnotationPresent(Disabled.class)));
        }
      }
    }
  }

  @Test
  void theCheckedInTableMatchesTheDeclarations() throws Exception {
    String table = SinkDeliveryTable.markdown(COMMANDS);
    if (Boolean.getBoolean("sinkDelivery.update")) {
      Files.writeString(TABLE, page(table));
    }
    assertEquals(page(table), Files.readString(TABLE));
  }

  private static String page(String table) {
    return """
        # Sink delivery

        Generated from the declaration next to each sink. To update it, run
        `./gradlew :runner:test --tests '*SinkDeliveryContractTest' -DsinkDelivery.update=true`.

        A job that sets `SINK_SPILL_AFTER_MS` gives every sink without store-and-forward a local disk
        queue; this table describes sinks without it.

        """
        + table;
  }
}
