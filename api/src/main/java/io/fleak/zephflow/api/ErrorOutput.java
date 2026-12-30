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

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.fleak.zephflow.api.structure.RecordFleakData;

/**
 * Created by bolei on 4/17/24
 *
 * @param destinationFailure whether a sink could not deliver the record because of its destination,
 *     rather than because of what the record holds
 */
public record ErrorOutput(
    RecordFleakData inputEvent, String errorMessage, @JsonIgnore boolean destinationFailure) {

  public ErrorOutput(RecordFleakData inputEvent, String errorMessage) {
    this(inputEvent, errorMessage, false);
  }

  public static ErrorOutput undelivered(RecordFleakData inputEvent, String errorMessage) {
    return new ErrorOutput(inputEvent, errorMessage, true);
  }
}
