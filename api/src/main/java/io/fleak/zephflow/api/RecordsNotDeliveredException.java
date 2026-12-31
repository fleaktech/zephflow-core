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
package io.fleak.zephflow.api;

import java.util.Map;
import java.util.stream.Collectors;

/**
 * Thrown by {@link SourceEventAcceptor#checkLastWrites} when records were neither delivered nor
 * reported to the source, which will not read them again.
 */
public class RecordsNotDeliveredException extends RuntimeException {

  /** {@code recordsBySink} names each sink as users see it. */
  public RecordsNotDeliveredException(Map<String, Long> recordsBySink) {
    super(
        "The run ended with records that were neither delivered nor dead-lettered: "
            + recordsBySink.entrySet().stream()
                .map(
                    lost ->
                        "sink "
                            + lost.getKey()
                            + " did not confirm the delivery of "
                            + lost.getValue()
                            + (lost.getValue() == 1 ? " record" : " records"))
                .collect(Collectors.joining(", ")));
  }
}
