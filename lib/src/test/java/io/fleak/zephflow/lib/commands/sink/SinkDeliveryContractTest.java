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
import java.util.stream.Collectors;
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
  void theSplunkAndKafkaModesListEveryAnswerTheyGiveRecordsUpOn() {
    assertEquals(
        Map.of(
            "default",
            "a refusal other than 429 or 5xx that is not about one record or the batch's size, such as"
                + " a refused token (401, 403), a wrong URL (404) or a refused index (400)",
            "storeAndForwardEnabled",
            "a refused data channel (400 with code 10 or 11), or an index the record itself sets"),
        knownGaps("splunkhecsink"));
    assertEquals(
        Map.of(
            "WAIT_FOR_ACK, acks=0 or 1 in properties",
            "a record a broker accepts and then loses; with acks=0 also one it refuses or never"
                + " receives",
            "WAIT_FOR_ACK, storeAndForwardEnabled",
            "an error Kafka does not retry, such as a refused login or topic; with acks=0 or 1 in"
                + " properties also a record a broker accepts and then loses, and with acks=0 one it"
                + " refuses or never receives",
            "FIRE_AND_FORGET",
            "any failed send, a record a broker accepts and then loses (acks=1 by default), or a"
                + " record in memory when the worker crashes, or stops before it is sent"),
        knownGaps("kafkasink"));
  }

  private static Map<String, String> knownGaps(String sink) {
    return COMMANDS.get(sink).deliveryContracts().stream()
        .filter(contract -> contract.knownGap() != null)
        .collect(Collectors.toMap(SinkDeliveryContract::mode, SinkDeliveryContract::knownGap));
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

        The last column lists failures of the worker, the network or the destination. Every sink also
        gives up on a record that can't be encoded or that the destination refuses for its content. On
        an at-least-once row, an empty cell means that no such failure is known. On a "not yet
        verified" row, it means that the sink has not been checked, not that it is safe.

        Giving up means that the sink reports the record as an error, which a dead-letter queue can
        keep if one is configured. These records never get there: what `FIRE_AND_FORGET` loses after
        the sink has returned, what a broker loses with `acks` 0 or 1, and what is rejected while
        store-and-forward replays it.

        """
        + table;
  }
}
