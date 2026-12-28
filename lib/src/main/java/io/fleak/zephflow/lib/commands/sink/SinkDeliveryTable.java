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

import io.fleak.zephflow.api.CommandFactory;
import io.fleak.zephflow.api.CommandType;
import io.fleak.zephflow.api.SinkDeliveryContract;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.commons.lang3.StringUtils;

/** The delivery contracts of a set of commands, as one Markdown table. */
public final class SinkDeliveryTable {

  private static final String HEADER =
      """
      | Sink | Mode | Guarantee | Buffers by default | Store-and-forward | Duplicates possible | Crash test | Gives records up on |
      |---|---|---|---|---|---|---|---|
      """;

  private SinkDeliveryTable() {}

  /** The sinks among {@code commands} that declare no contract, sorted. */
  public static List<String> undeclared(Map<String, CommandFactory> commands) {
    return sinks(commands).entrySet().stream()
        .filter(sink -> sink.getValue().deliveryContracts().isEmpty())
        .map(Map.Entry::getKey)
        .toList();
  }

  public static String markdown(Map<String, CommandFactory> commands) {
    StringBuilder table = new StringBuilder(HEADER);
    sinks(commands)
        .forEach(
            (name, factory) ->
                factory
                    .deliveryContracts()
                    .forEach(contract -> table.append(row(name, contract)).append('\n')));
    return table.toString();
  }

  private static TreeMap<String, CommandFactory> sinks(Map<String, CommandFactory> commands) {
    TreeMap<String, CommandFactory> sinks = new TreeMap<>(commands);
    sinks.values().removeIf(factory -> factory.commandType() != CommandType.SINK);
    return sinks;
  }

  private static String row(String name, SinkDeliveryContract contract) {
    return "| "
        + String.join(
            " | ",
            name,
            StringUtils.defaultString(contract.mode()),
            guarantee(contract.guarantee()),
            buffer(contract.buffer()),
            storeAndForward(contract.storeAndForward()),
            contract.duplicatesPossible() ? "yes" : "no",
            StringUtils.substringAfterLast(StringUtils.defaultString(contract.crashTest()), "."),
            StringUtils.defaultString(contract.knownGap()))
        + " |";
  }

  private static String guarantee(SinkDeliveryContract.Guarantee guarantee) {
    return switch (guarantee) {
      case AT_LEAST_ONCE -> "at-least-once";
      case BEST_EFFORT -> "best-effort";
      case NOT_YET_VERIFIED -> "not yet verified";
    };
  }

  private static String buffer(SinkDeliveryContract.Buffer buffer) {
    return switch (buffer) {
      case null -> "no";
      case SinkDeliveryContract.RecordBuffer(int maxRecords, Duration maxWait) ->
          "up to %,d records or %d s".formatted(maxRecords, maxWait.toSeconds());
      case SinkDeliveryContract.MemoryBuffer(long maxBytes) ->
          "up to %d MiB".formatted(maxBytes >> 20);
    };
  }

  private static String storeAndForward(SinkDeliveryContract.StoreAndForward storeAndForward) {
    return storeAndForward == null
        ? "no"
        : "%d MiB by default, then new records are dropped as errors"
            .formatted(storeAndForward.defaultMaxBytes() >> 20);
  }
}
