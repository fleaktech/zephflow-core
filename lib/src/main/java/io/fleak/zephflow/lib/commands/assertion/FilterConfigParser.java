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
package io.fleak.zephflow.lib.commands.assertion;

import static io.fleak.zephflow.api.ConfigurationPath.of;
import static io.fleak.zephflow.api.ConfigurationValidationException.require;

import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.api.ConfigParser;
import io.fleak.zephflow.lib.commands.eval.EvalCommandDto;
import io.fleak.zephflow.lib.commands.eval.EvalConfigParser;
import java.util.Map;

/**
 * Parses a filter node: either an {@code expression}, or {@code notMatched: true} for a filter that
 * keeps the events none of its sibling filters kept.
 */
public class FilterConfigParser implements ConfigParser {
  private static final String NOT_MATCHED = "notMatched";
  private static final String EXPRESSION = "expression";

  // the runner routes a not-matched filter only the events it must keep, so it keeps every one
  private static final String KEEP_EVERY_EVENT = "true";

  private final EvalConfigParser expressionParser = new EvalConfigParser(false);

  @Override
  public CommandConfig parseConfig(Map<String, Object> config) {
    Object notMatched = config.get(NOT_MATCHED);
    require(
        notMatched == null || notMatched instanceof Boolean,
        of(NOT_MATCHED),
        "Not matched must be true or false");
    if (!Boolean.TRUE.equals(notMatched)) {
      return expressionParser.parseConfig(config);
    }
    require(
        !config.containsKey(EXPRESSION), of(EXPRESSION), "A not-matched filter has no expression");
    return new EvalCommandDto.Config(KEEP_EVERY_EVENT, false, true);
  }
}
