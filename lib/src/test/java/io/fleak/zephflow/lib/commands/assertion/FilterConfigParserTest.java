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

import static org.junit.jupiter.api.Assertions.*;

import io.fleak.zephflow.api.ConfigurationPath;
import io.fleak.zephflow.api.ConfigurationValidationException;
import io.fleak.zephflow.lib.commands.eval.EvalCommandDto;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class FilterConfigParserTest {
  private final FilterConfigParser parser = new FilterConfigParser();

  @Test
  void parsesAnExpressionFilter() {
    assertEquals(
        new EvalCommandDto.Config("$.a == 1", false, false),
        parser.parseConfig(Map.of("expression", "$.a == 1")));
  }

  @Test
  void parsesAnExpressionFilterWhenNotMatchedIsFalse() {
    assertEquals(
        new EvalCommandDto.Config("$.a == 1", false, false),
        parser.parseConfig(Map.of("expression", "$.a == 1", "notMatched", false)));
  }

  @Test
  void parsesANotMatchedFilterAsKeepingEveryEventItIsRouted() {
    assertEquals(
        new EvalCommandDto.Config("true", false, true),
        parser.parseConfig(Map.of("notMatched", true)));
  }

  @Test
  void rejectsANotMatchedFilterWithAnExpression() {
    ConfigurationValidationException failure =
        assertThrows(
            ConfigurationValidationException.class,
            () -> parser.parseConfig(Map.of("notMatched", true, "expression", "$.a == 1")));

    assertEquals(ConfigurationPath.of("expression"), failure.issues().getFirst().path());
  }

  @Test
  void rejectsANotMatchedValueThatIsNotABoolean() {
    Map<String, Object> config = new HashMap<>();
    config.put("notMatched", "yes");
    config.put("expression", "$.a == 1");

    ConfigurationValidationException failure =
        assertThrows(ConfigurationValidationException.class, () -> parser.parseConfig(config));

    assertEquals(ConfigurationPath.of("notMatched"), failure.issues().getFirst().path());
  }

  @Test
  void stillRequiresAnExpressionWhenNotMatchedIsAbsent() {
    assertThrows(ConfigurationValidationException.class, () -> parser.parseConfig(Map.of()));
  }
}
