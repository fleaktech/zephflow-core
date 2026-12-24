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
package io.fleak.zephflow.lib.commands.eval;

import static io.fleak.zephflow.lib.TestUtils.JOB_CONTEXT;
import static io.fleak.zephflow.lib.TestUtils.deepJson;
import static io.fleak.zephflow.lib.TestUtils.deepRecord;
import static io.fleak.zephflow.lib.TestUtils.onGridStack;
import static io.fleak.zephflow.lib.utils.JsonUtils.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.ScalarCommand;
import io.fleak.zephflow.api.execution.RunObserver;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.utils.JsonUtils;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Created by bolei on 10/20/24 */
class EvalCommandTest {

  @Test
  public void testArrayFunction() throws IOException {
    String evalExpr =
        """
dict(
    attachments=array($.attachments.snmp_pdf, $.attachments.f1)
)""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/eval_test_1.json");
    FleakData expected = FleakData.wrap(Map.of("attachments", List.of("s3://a.pdf", "s3://b.pdf")));
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);

    evalExpr =
        """
dict(
    attachments=array()
)""";
    expected = FleakData.wrap(Map.of("attachments", List.of()));
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testArrayForEach() throws IOException {
    String evalExpr =
        """
dict(
    devices=arr_foreach(
        $.resp.Test1,
        elem,
        dict(
            osVersion=elem.operation_system,
            source=$.integration,
            pdf_attachment=$.attachments.snmp_pdf,
            ip=elem.ipAddr
        )
    )
)""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/eval_test_1.json");
    FleakData expected =
        loadFleakDataFromJsonResource("/eval/eval_test_1_expected_array_foreach_dict.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testNestedArrayForEach() throws IOException {
    String evalExpr =
        """
dict(
  val = arr_foreach($.numbers, groupElem,
      arr_foreach(groupElem.values, valueElem,
          dict(
              groupName = groupElem.group,
              value = valueElem
          )
      )
  )
)
""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/eval_test_2.json");
    FleakData expected =
        loadFleakDataFromJsonResource("/eval/eval_test_2_expected_nested_arr_foreach.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testArrToDict() {
    String evalExpr =
        """
dict(
  metrics=arr_to_dict($.columns, elem, elem.key, array(parse_float(elem.value)))
)""";
    RecordFleakData inputEvent =
        (RecordFleakData)
            FleakData.wrap(
                Map.of(
                    "columns",
                    List.of(
                        Map.of("key", "cpu", "value", "0.85"),
                        Map.of("key", "mem", "value", "0.62"),
                        Map.of("key", "disk", "value", "0.33"))));
    FleakData expected =
        FleakData.wrap(
            Map.of(
                "metrics",
                Map.of(
                    "cpu", List.of(0.85),
                    "mem", List.of(0.62),
                    "disk", List.of(0.33))));
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testDict() throws IOException {
    String evalExpr =
        """
dict(
  city=$.address.city,
  state=$.address.state,
  foo= dict(
    tag0=$.tags[0],
    tag1=$.tags[1]
  )
)
""";

    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/eval_test_3.json");
    FleakData expected = loadFleakDataFromJsonResource("/eval/eval_test_3_expected_dict.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testArrFlatten() throws IOException {
    String evalExpr =
        """
dict(
  val = arr_flatten(
    arr_foreach($.numbers, groupElem,
      arr_foreach(groupElem.values, valueElem,
          dict(
              groupName = groupElem.group,
              value = valueElem
          )
      )
    )
  )
)
""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/eval_test_2.json");
    FleakData expected = loadFleakDataFromJsonResource("/eval/eval_test_2_expected_flatten.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testArrFlattenMixedInput() {
    String evalExpr = "dict(result = arr_flatten($.f))";
    RecordFleakData inputEvent =
        (RecordFleakData)
            loadFleakDataFromJsonString(
                """
            {"f": [[1, 2], 3, [4, 5]]}
            """);
    FleakData expected = FleakData.wrap(Map.of("result", List.of(1, 2, 3, 4, 5)));
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testRangeSizeLimit() {
    String evalExpr = "dict(result = range(0, 2000000000))";
    RecordFleakData inputEvent = (RecordFleakData) FleakData.wrap(Map.of("x", 1));
    ScalarCommand.ProcessResult result = runEval(inputEvent, evalExpr);
    assertEquals(1, result.getFailureEvents().size());
    assertTrue(
        result.getFailureEvents().get(0).errorMessage().contains("exceeding maximum of 1000000"));
  }

  @Test
  public void existsErrorOutputKeepsExpressionAsWritten() {
    RecordFleakData inputEvent = (RecordFleakData) FleakData.wrap(Map.of("a", "1"));
    ScalarCommand.ProcessResult result = runEval(inputEvent, "dict(e = exists($.a + \"b\"))");
    assertEquals(1, result.getFailureEvents().size());
    assertTrue(
        result
            .getFailureEvents()
            .getFirst()
            .errorMessage()
            .contains("exists expects a path expression such as $.a.b but found: $.a + \"b\""),
        result.getFailureEvents().getFirst().errorMessage());
  }

  @Test
  public void testRegexMatch() {
    RecordFleakData inputEvent =
        (RecordFleakData) FleakData.wrap(Map.of("email", "test@example.com", "bad", "notanemail"));

    String evalExpr = "dict(valid = regex_match($.email, \"^[a-zA-Z0-9._%+-]+@.*$\"))";
    FleakData expected = FleakData.wrap(Map.of("valid", true));
    testEval(inputEvent, evalExpr, expected);

    evalExpr = "dict(valid = regex_match($.bad, \"^[a-zA-Z0-9._%+-]+@.*$\"))";
    expected = FleakData.wrap(Map.of("valid", false));
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testTimestampRoundTrip() {
    // Test that ts_str_to_epoch and epoch_to_ts_str are consistent (both use UTC)
    RecordFleakData inputEvent =
        (RecordFleakData) FleakData.wrap(Map.of("ts", "2024-01-15 12:30:45"));
    String evalExpr =
        """
        dict(
          epoch = ts_str_to_epoch($.ts, "yyyy-MM-dd HH:mm:ss"),
          back = epoch_to_ts_str(ts_str_to_epoch($.ts, "yyyy-MM-dd HH:mm:ss"), "yyyy-MM-dd HH:mm:ss")
        )
        """;
    FleakData expected =
        FleakData.wrap(Map.of("epoch", 1705321845000L, "back", "2024-01-15 12:30:45"));
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testRegexMatchEscapeSequences() {
    // Test \\d+ matches digits (user types: regex_match($.num, "\\d+"))
    RecordFleakData inputEvent = (RecordFleakData) FleakData.wrap(Map.of("num", "12345"));
    String evalExpr =
        """
        dict(valid = regex_match($.num, "\\\\d+"))
        """;
    FleakData expected = FleakData.wrap(Map.of("valid", true));
    testEval(inputEvent, evalExpr, expected);

    // Test \\. matches literal dot (user types: "\\d+\\.\\d+\\.\\d+")
    inputEvent = (RecordFleakData) FleakData.wrap(Map.of("ver", "1.2.3"));
    evalExpr =
        """
        dict(valid = regex_match($.ver, "\\\\d+\\\\.\\\\d+\\\\.\\\\d+"))
        """;
    expected = FleakData.wrap(Map.of("valid", true));
    testEval(inputEvent, evalExpr, expected);

    // Test \\s+ matches whitespace (user types: "hello\\s+world")
    inputEvent = (RecordFleakData) FleakData.wrap(Map.of("text", "hello world"));
    evalExpr =
        """
        dict(valid = regex_match($.text, "hello\\\\s+world"))
        """;
    expected = FleakData.wrap(Map.of("valid", true));
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testGrok() throws IOException {
    String evalExpr =
        """
dict(
  grok_result = grok($.__raw__, "%{GREEDYDATA:timestamp} %{HOSTNAME:hostname} %{WORD:program}\\\\[%{POSINT:pid}\\\\]: %ASA-%{INT:level}-%{INT:message_number}: %{GREEDYDATA:message_text}")
)
""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_305011_parsed.json");

    FleakData expected = loadFleakDataFromJsonResource("/eval/eval_test_grok_expected.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testDictMerge() throws IOException {
    String evalExpr =
        """
dict_merge(
  $,
  grok($.__raw__, "%{GREEDYDATA:timestamp} %{HOSTNAME:hostname} %{WORD:program}\\\\[%{POSINT:pid}\\\\]: %ASA-%{INT:level}-%{INT:message_number}: %{GREEDYDATA:message_text}")
)
""";

    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_305011_raw.json");
    FleakData expected = loadFleakDataFromJsonResource("/eval/eval_test_dict_merge_expected.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testDurationStrToMills() throws IOException {
    String evalExpr =
        """
dict(
  duration=duration_str_to_mills($.duration_str)
)
""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/eval_test_3.json");
    FleakData expected =
        loadFleakDataFromJsonResource("/eval/eval_test_duration_str_to_millis_expected.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testCaseWhen() throws IOException {

    // should match $.age > 21 first and return
    String evalExpr =
        """
dict(
  duration = case(
    $.age > 21 => duration_str_to_mills($.duration_str),
    $.age > 20 => str_split($.address.city, ' '),
    _ => 100
  )
)
""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/eval_test_3.json");

    FleakData expected =
        loadFleakDataFromJsonResource("/eval/eval_test_duration_str_to_millis_expected.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testNull() {
    String evalExpr =
        """
dict(
  val = case(
    $.k > 21 => true,
    _ => null
  )
)
""";
    Map<String, Object> payload = new HashMap<>();
    payload.put("k", null);
    RecordFleakData inputEvent = (RecordFleakData) FleakData.wrap(payload);

    Map<String, Object> expectedPayload = new HashMap<>();
    expectedPayload.put("val", null);
    FleakData expected = FleakData.wrap(expectedPayload);
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testNull2() {
    String evalExpr =
        """
dict(
  val = case(
    $.k == null => true,
    _ => false
  )
)
""";
    Map<String, Object> payload = new HashMap<>();
    payload.put("k", null);
    RecordFleakData inputEvent = (RecordFleakData) FleakData.wrap(payload);
    FleakData expected = FleakData.wrap(Map.of("val", true));
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testNull3() {
    String evalExpr =
        """
dict(
  val = $.securityContext.domain
)
""";
    RecordFleakData inputEvent =
        (RecordFleakData)
            FleakData.wrap(
                fromJsonString(
                    """
  {
  "securityContext": {
    "isp": "google",
    "domain": null
  }
}
""",
                    new TypeReference<Map<String, Object>>() {}));
    Map<String, Object> expectedPayload = new HashMap<>();
    expectedPayload.put("val", null);
    FleakData expected = FleakData.wrap(expectedPayload);
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testUpper() {
    String evalExpr =
        """
dict(
  val = upper($.k)
)
""";
    RecordFleakData inputEvent = (RecordFleakData) FleakData.wrap(Map.of("k", "abc"));
    FleakData expected = FleakData.wrap(Map.of("val", "ABC"));
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testLower() {
    String evalExpr =
        """
dict(
  val = lower($.k)
)
""";
    RecordFleakData inputEvent = (RecordFleakData) FleakData.wrap(Map.of("k", "ABC"));
    FleakData expected = FleakData.wrap(Map.of("val", "abc"));
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testToString() {
    String evalExpr =
        """
dict(
  val = to_str($.k)
)
""";
    RecordFleakData inputEvent = (RecordFleakData) FleakData.wrap(Map.of("k", 123));
    FleakData expected = FleakData.wrap(Map.of("val", "123"));
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);

    inputEvent = (RecordFleakData) FleakData.wrap(Map.of("kk", 123));
    Map<String, Object> expectedPayload = new HashMap<>();
    expectedPayload.put("val", null);
    expected = FleakData.wrap(expectedPayload);
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testStrContains() {
    String evalExpr =
        """
dict(
  contains = str_contains($.k, $.sub_str)
)
""";
    RecordFleakData inputEvent =
        (RecordFleakData) FleakData.wrap(Map.of("k", "foo", "sub_str", "oo"));
    FleakData expected = FleakData.wrap(Map.of("contains", true));
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);

    inputEvent = (RecordFleakData) FleakData.wrap(Map.of("k", "foo", "sub_str", "xyz"));
    expected = FleakData.wrap(Map.of("contains", false));
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testSizeFunction() {
    String evalExpr =
        """
dict(
  s = size_of($.k)
)
""";
    RecordFleakData inputEvent = (RecordFleakData) FleakData.wrap(Map.of("k", "foo"));
    FleakData expected = FleakData.wrap(Map.of("s", 3));
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);

    inputEvent = (RecordFleakData) FleakData.wrap(Map.of("k", List.of()));
    expected = FleakData.wrap(Map.of("s", 0));
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);

    inputEvent = (RecordFleakData) FleakData.wrap(Map.of("k", List.of(1)));
    expected = FleakData.wrap(Map.of("s", 1));
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);

    inputEvent = (RecordFleakData) FleakData.wrap(Map.of("k", Map.of()));
    expected = FleakData.wrap(Map.of("s", 0));
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);

    inputEvent = (RecordFleakData) FleakData.wrap(Map.of("k", Map.of("kk", "vv")));
    expected = FleakData.wrap(Map.of("s", 1));
    assert expected != null;
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testMappingOcsf_CiscoAsa106023() throws IOException {
    String evalExpr =
        """
dict(
    activity_id = 5,
    activity_name = "Refuse",
    category_name = "Network Activity",
    category_uid = 4,
    class_name = "Network Activity",
    class_uid = 4001,
    time = ts_str_to_epoch($.timestamp, "MMM dd yyyy HH:mm:ss"),
    raw_data = $.__raw__,
    src_endpoint = dict(
      ip = $.source_ip,
      port = parse_int($.source_port),
      interface_name = $.source_interface
    ),
    dst_endpoint = dict(
      ip = $.dest_ip,
      port = parse_int($.dest_port),
      interface_name = $.dest_interface
    ),
    connection_info = dict(
      boundary = "External",
      boundary_id = 3,
      direction = "Inbound",
      direction_id = 1,
      protocol_name = $.protocol
    ),
    metadata= dict(
      event_code = $.message_number,
      original_time=$.timestamp,
      product = dict(
        vendor_name = "Cisco",
        name = "Cisco ASA",
        version = "Unknown"
      ),
      version = "1.3.0"
    ),
    severity_id =5,
    severity = "Critical",
    type_name = "Network Activity: Refuse",
    type_uid = 400105,
    status = "Failure",
    status_id = 2,
    unmapped = dict (
      rule_ids =  $.rule_ids,
      program = $.program,
      pid = $.pid
     )
)""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_106023_parsed.json");

    FleakData expected = loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_106023_ocsf.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testMappingOcsf_CiscoAsa302013() throws IOException {
    String evalExpr =
        """
dict(
    activity_id = 1,
    activity_name = "Open",
    category_name = "Network Activity",
    category_uid = 4,
    class_name = "Network Activity",
    class_uid = 4001,
    time = ts_str_to_epoch($.timestamp, "MMM dd yyyy HH:mm:ss"),
    raw_data = $.__raw__,
    src_endpoint = dict(
      ip = $.source_ip,
      port = parse_int($.source_port),
      interface_name = $.source_interface
    ),
    dst_endpoint = dict(
      ip = $.dest_ip,
      port = parse_int($.dest_port),
      interface_name = $.dest_interface
    ),
    connection_info = dict(
      boundary = "External",
      boundary_id = 3,
      direction = "Outbound",
      direction_id = 2,
      protocol_name = $.protocol,
      uid = $.connection_id
    ),
    severity_id =1,
    severity = "Informational",
    status = "Success",
    status_id = 1,
    type_name = "Network Activity: Open",
    type_uid = 400101,
    metadata= dict(
      event_code = $.message_number,
      original_time=$.timestamp,
      product = dict(
        vendor_name = "Cisco",
        name = "Cisco ASA",
        version = "Unknown"
      ),
      version = "1.3.0"
    ),
    unmapped = dict (
      program = $.program,
      pid = $.pid
    )
)""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_302013_parsed.json");

    FleakData expected = loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_302013_ocsf.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testMappingOcsf_CiscoAsa302014() throws IOException {
    String evalExpr =
        """
dict(
    activity_id = 3,
    activity_name = "Reset",
    category_name = "Network Activity",
    category_uid = 4,
    class_name = "Network Activity",
    class_uid = 4001,
    time = ts_str_to_epoch($.timestamp, "MMM dd yyyy HH:mm:ss"),
    raw_data = $.__raw__,
    src_endpoint = dict(
      ip = $.source_ip,
      port = parse_int($.source_port),
      interface_name = $.source_interface
    ),
    dst_endpoint = dict(
      ip = $.dest_ip,
      port = parse_int($.dest_port),
      interface_name = $.dest_interface
    ),
    connection_info = dict(
      boundary = "External",
      boundary_id = 3,
      direction = "Inbound",
      direction_id = 1,
      protocol_name = $.protocol,
      uid = $.connection_id
    ),
    severity_id =1,
    severity = "Informational",
    type_name = "Network Activity: Reset",
    type_uid = 400103,
    duration = duration_str_to_mills($.duration),
    status_id = 2,
    status = "Failure",
    status_detail = $.reason,
    traffic = dict(
      bytes = parse_int($.bytes)
    ),
    metadata= dict(
      event_code = $.message_number,
      original_time=$.timestamp,
      product = dict(
        vendor_name = "Cisco",
        name = "Cisco ASA",
        version = "Unknown"
      ),
      version = "1.3.0"
    ),
    unmapped = dict (
      program = $.program,
      pid = $.pid
    )
)""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_302014_parsed.json");

    FleakData expected = loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_302014_ocsf.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testMappingOcsf_CiscoAsa302015() throws IOException {
    String evalExpr =
        """
dict(
    activity_id = 1,
    activity_name = "Open",
    category_name = "Network Activity",
    category_uid = 4,
    class_name = "Network Activity",
    class_uid = 4001,
    time = ts_str_to_epoch($.timestamp, "MMM dd yyyy HH:mm:ss"),
    raw_data = $.__raw__,
    src_endpoint = dict(
      ip = $.source_ip,
      port = parse_int($.source_port),
      interface_name = $.source_interface
    ),
    dst_endpoint = dict(
      ip = $.dest_ip,
      port = parse_int($.dest_port),
      interface_name = $.dest_interface
    ),
    connection_info = dict(
      boundary = "External",
      boundary_id = 3,
      direction = "Outbound",
      direction_id = 2,
      protocol_name = $.protocol,
      uid = $.connection_id
    ),
    severity_id =1,
    severity = "Informational",
    status = "Success",
    status_id = 1,
    type_name = "Network Activity: Open",
    type_uid = 400101,
    metadata= dict(
      event_code = $.message_number,
      original_time=$.timestamp,
      product = dict(
        vendor_name = "Cisco",
        name = "Cisco ASA",
        version = "Unknown"
      ),
      version = "1.3.0"
    ),
    unmapped = dict (
      program = $.program,
      pid = $.pid
    )
)""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_302015_parsed.json");

    FleakData expected = loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_302015_ocsf.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testMappingOcsf_CiscoAsa302016() throws IOException {
    String evalExpr =
        """
dict(
    activity_id = 2,
    activity_name = "Close",
    category_name = "Network Activity",
    category_uid = 4,
    class_name = "Network Activity",
    class_uid = 4001,
    time = ts_str_to_epoch($.timestamp, "MMM dd yyyy HH:mm:ss"),
    raw_data = $.__raw__,
    src_endpoint = dict(
      ip = $.source_ip,
      port = parse_int($.source_port),
      interface_name = $.source_interface
    ),
    dst_endpoint = dict(
      ip = $.dest_ip,
      port = parse_int($.dest_port),
      interface_name = $.dest_interface
    ),
    connection_info = dict(
      boundary = "External",
      boundary_id = 3,
      direction = "Inbound",
      direction_id = 1,
      protocol_name = $.protocol,
      uid = $.connection_id
    ),
    severity_id =1,
    severity = "Informational",
    type_name = "Network Activity: Close",
    type_uid = 400102,
    duration = duration_str_to_mills($.duration),
    status_id = 1,
    status = "Success",
    traffic = dict(
      bytes = parse_int($.bytes)
    ),
    metadata= dict(
      event_code = $.message_number,
      original_time=$.timestamp,
      product = dict(
        vendor_name = "Cisco",
        name = "Cisco ASA",
        version = "Unknown"
      ),
      version = "1.3.0"
    ),
    unmapped = dict (
      program = $.program,
      pid = $.pid
    )
)""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_302016_parsed.json");

    FleakData expected = loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_302016_ocsf.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testMappingOcsf_CiscoAsa305011() throws IOException {
    String evalExpr =
        """
dict(
    activity_id = 1,
    activity_name = "Open",
    category_name = "Network Activity",
    category_uid = 4,
    class_name = "Network Activity",
    class_uid = 4001,
    time = ts_str_to_epoch($.timestamp, "MMM dd yyyy HH:mm:ss"),
    raw_data = $.__raw__,
    src_endpoint = dict(
      ip = $.source_ip,
      port = parse_int($.source_port),
      interface_name = $.source_zone
    ),
    dst_endpoint = dict(
      ip = $.dest_ip,
      port = parse_int($.dest_port),
      interface_name = $.dest_zone
    ),
    connection_info = dict(
      boundary = "External",
      boundary_id = 3,
      protocol_name = $.protocol,
      direction_id = 2,
      direction = "Outbound"
    ),
    severity_id = 1,
    severity = "Informational",
    status_id = 1,
    status = "Success",
    type_name = "Network Activity: Open",
    type_uid = 400101,
    metadata= dict(
      event_code = $.message_number,
      original_time=$.timestamp,
      product = dict(
        vendor_name = "Cisco",
        name = "Cisco ASA",
        version = "Unknown"
      ),
      version = "1.3.0"
    ),
    unmapped = dict(
      program = $.program,
      pid = $.pid
    )
)""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_305011_parsed.json");

    FleakData expected = loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_305011_ocsf.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testMappingOcsf_CiscoAsa305012() throws IOException {
    String evalExpr =
        """
dict(
    activity_id = 2,
    activity_name = "Close",
    category_name = "Network Activity",
    category_uid = 4,
    class_name = "Network Activity",
    class_uid = 4001,
    time = ts_str_to_epoch($.timestamp, "MMM dd yyyy HH:mm:ss"),
    raw_data = $.__raw__,
    src_endpoint = dict(
      ip = $.source_ip,
      port = parse_int($.source_port),
      interface_name = $.source_interface
    ),
    dst_endpoint = dict(
      ip = $.dest_ip,
      port = parse_int($.dest_port),
      interface_name = $.dest_interface
    ),
    connection_info = dict(
      boundary = "External",
      boundary_id = 3,
      protocol_name = $.protocol,
      direction_id = 2,
      direction = "Outbound"
    ),
    duration = duration_str_to_mills($.duration),
    severity_id = 1,
    severity = "Informational",
    status_id = 1,
    status = "Success",
    type_name = "Network Activity: Close",
    type_uid = 400102,
    metadata= dict(
      event_code = $.message_number,
      original_time=$.timestamp,
      product = dict(
        vendor_name = "Cisco",
        name = "Cisco ASA",
        version = "Unknown"
      ),
      version = "1.3.0"
    ),
    unmapped = dict(
      program = $.program,
      pid = $.pid
    )
)""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_305012_parsed.json");

    FleakData expected = loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_305012_ocsf.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testMappingOcsf_CiscoAsa113019() throws IOException {
    String evalExpr =
        """
dict(
   activity_id = 2,
   activity_name = "Close",
   category_name = "Network Activity",
   category_uid = 4,
   class_name = "Tunnel Activity",
   class_uid = 4014,
   time = ts_str_to_epoch($.timestamp, "MMM dd yyyy HH:mm:ss"),
   duration = duration_str_to_mills($.duration),
   raw_data = $.__raw__,
   user = dict(
     name = $.username,
     groups = array(
       dict(
         name = $.group_name
       )
     )
   ),
   src_endpoint = dict(
     ip = $.peer_ip
   ),
   connection_info = dict(
     boundary = "External",
     boundary_id = 3,
     direction_id = 1,
     direction = "Inbound",
     protocol_name = $.session_type
   ),
   severity_id = 2,
   severity = "Low",
   status_id = 2,
   status = "Failure",
   type_name = "Tunnel Activity: Close",
   type_uid = 401402,
   protocol_name = $.session_type,
   session = dict(
     is_vpn = true
   ),
   traffic = dict(
     bytes_out = $.bytes_xmt,
     bytes_in = $.bytes_rcv
   ),
   status_detail = $.disconnect_reason,
   metadata = dict(
     event_code = $.message_number,
     original_time = $.timestamp,
     product = dict(
       vendor_name = "Cisco",
       name = "Cisco ASA",
       version = "Unknown"
     ),
     version = "1.3.0"
   ),
   unmapped = dict(
     program = $.program,
     pid = $.pid
   )
 )""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_113019_parsed.json");

    FleakData expected = loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_113019_ocsf.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testMappingOcsf_CiscoAsa113039() throws IOException {
    String evalExpr =
        """
dict(
   activity_id = 1,
   activity_name = "Open",
   category_name = "Network Activity",
   category_uid = 4,
   class_name = "Tunnel Activity",
   class_uid = 4014,
   time = ts_str_to_epoch($.timestamp, "MMM dd yyyy HH:mm:ss"),
   raw_data = $.__raw__,
   user = dict(
     name = $.username,
     groups = array(
       dict(
         name = $.group_name
       )
     )
   ),
   src_endpoint = dict(
     ip = $.ip_address
   ),
   connection_info = dict(
     boundary = "External",
     boundary_id = 3,
     direction_id = 1,
     direction = "Inbound"
   ),
   severity_id = 1,
   severity = "Informational",
   status_id = 1,
   status = "Success",
   type_name = "Tunnel Activity: Open",
   type_uid = 401401,
   session = dict(
     is_vpn = true
   ),
   metadata = dict(
     event_code = $.message_number,
     original_time = $.timestamp,
     product = dict(
       vendor_name = "Cisco",
       name = "Cisco ASA",
       version = "Unknown"
     ),
     version = "1.3.0"
   ),
   unmapped = dict(
     program = $.program,
     pid = $.pid
   )
 )""";
    RecordFleakData inputEvent =
        (RecordFleakData) loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_113039_parsed.json");

    FleakData expected = loadFleakDataFromJsonResource("/eval/cisco/cisco_asa_113039_ocsf.json");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testEval_PythonFunc() {
    String evalExpr =
        """
dict(
  pyData1 = python(
    '
# Script 1
def process_req(req_value, factor):
  return (req_value + 1) * factor
',
    $.request.value,
    $.settings.factor
  ),
  pyData2 = python(
    '
# Script 2
def format_user(name, roles):
  return name.upper() + " roles: " + str(roles)
',
    $.user.name,
    $.user.roles
  ),
   pyData3 = python(
     '
# Script 3
def process_req(req_value, factor):
  return (req_value + 1) * factor
',
     10.0,
     2
   )
)
""";
    RecordFleakData inputEvent =
        (RecordFleakData)
            FleakData.wrap(
                Map.of(
                    "user", Map.of("name", "Alice", "id", 123L, "roles", List.of("admin", "dev")),
                    "request", Map.of("value", 99.5, "items", List.of("apple", "banana")),
                    "settings", Map.of("factor", 5)));
    FleakData expected =
        JsonUtils.loadFleakDataFromJsonString(
            """
{
  "pyData3": 22,
  "pyData1": 502.5,
  "pyData2": "ALICE roles: ['admin', 'dev']"
}
""");
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  void testEval_PythonFunc2() {
    String evalExpr =
        """
        dict(
          endpoint=arr_foreach(
            $.resp["assets"],
            elem,
            dict(
              test1=python(
                  'def test(arg1):
                      return arg1*2',
                  elem["deviceModel"]
                )
            )
          )
        )
        """;
    RecordFleakData inputEvent =
        (RecordFleakData)
            loadFleakDataFromJsonString(
                """
            {
              "resp": {
                "assets": [
                  {
                    "deviceModel": "a"
                  },
                  {
                    "deviceModel": "b"
                  }
                ]
              }
            }
            """);
    FleakData outputEvent =
        loadFleakDataFromJsonString(
            """
{"endpoint":[{"test1":"aa"},{"test1":"bb"}]}
""");
    testEval(inputEvent, evalExpr, outputEvent);
  }

  @Test
  public void testArrayZip() {
    String inputEventStr =
        """
{
  "TTLs": [
    300,
    140
  ],
  "answers": [
    "s3-1-w.amazonaws.com",
    "s3-w.us-east-1.amazonaws.com"
  ],
  "trans_id": 60300
}
""";
    RecordFleakData inputEvent = (RecordFleakData) loadFleakDataFromJsonString(inputEventStr);
    String expectedOutputEventStr =
        """
{
  "answers": [
    {
      "rdata": "s3-1-w.amazonaws.com",
      "ttl": 300,
      "packet_uid": 60300
    },
    {
      "rdata": "s3-w.us-east-1.amazonaws.com",
      "ttl": 140,
      "packet_uid": 60300
    }
  ]
}
""";
    FleakData expected = loadFleakDataFromJsonString(expectedOutputEventStr);
    String evalExpr =
        """
dict(
  answers=arr_foreach(range(size_of($.TTLs)), idx, dict(
    rdata=$.answers[idx],
    ttl=$.TTLs[idx],
    packet_uid=$.trans_id
  ))
)
""";
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testArrayForEach_skipFailedElement_pythonFunc() {
    // arr_foreach with 3 elements: 1st and 3rd succeed, 2nd fails (python raises exception)
    // Expected: failed element is skipped, output contains only the 2 successful elements
    String evalExpr =
        """
dict(
    results=arr_foreach(
        $.items,
        elem,
        dict(
            val=python(
                'def process(v):
                    if v < 0:
                        raise ValueError("negative value not allowed")
                    return v * 2',
                elem.value
            )
        )
    )
)""";
    RecordFleakData inputEvent =
        (RecordFleakData)
            loadFleakDataFromJsonString(
                """
                {
                  "items": [
                    {"value": 1},
                    {"value": -1},
                    {"value": 3}
                  ]
                }
                """);
    FleakData expected =
        loadFleakDataFromJsonString(
            """
            {"results": [{"val": 2}, {"val": 6}]}
            """);
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testArrayForEach_skipFailedElement() {
    // arr_foreach with 3 elements: 1st and 3rd succeed, 2nd fails (parse_int on invalid string)
    // Expected: failed element is skipped, output contains only the 2 successful elements
    String evalExpr =
        """
dict(
    results=arr_foreach(
        $.items,
        elem,
        dict(
            val=parse_int(elem.str_val)
        )
    )
)""";
    RecordFleakData inputEvent =
        (RecordFleakData)
            loadFleakDataFromJsonString(
                """
                {
                  "items": [
                    {"str_val": "1"},
                    {"str_val": "not_a_number"},
                    {"str_val": "3"}
                  ]
                }
                """);
    FleakData expected =
        loadFleakDataFromJsonString(
            """
            {"results": [{"val": 1}, {"val": 3}]}
            """);
    testEval(inputEvent, evalExpr, expected);
  }

  @Test
  public void testOutputMultipleEvents() {
    String inputEventStr =
        """
        {
          "foo": 100,
          "arr":[
            {"k": 1},
            {"k": 2}
          ]
        }
        """;

    String evalExpr = "$.arr";
    RecordFleakData inputEvent = (RecordFleakData) loadFleakDataFromJsonString(inputEventStr);

    testEval(
        inputEvent,
        evalExpr,
        List.of(
            (RecordFleakData) FleakData.wrap(Map.of("k", 1)),
            (RecordFleakData) FleakData.wrap(Map.of("k", 2))));
  }

  @Test
  public void testOutputMultipleEvents_BadPath() {
    String inputEventStr =
        """
        {
          "arr":[
            {"k": 1},
            {"k": 2}
          ]
        }
        """;

    String evalExpr = "$.bad_field.some_field";
    RecordFleakData inputEvent = (RecordFleakData) loadFleakDataFromJsonString(inputEventStr);
    testEval(inputEvent, evalExpr, List.of());
  }

  @Test
  public void testOutputMultipleEvents_mixedArrayWithFailures() {
    String inputEventStr =
        """
        {
          "foo": 100,
          "arr":[
            {"k": 1},
            1,
            {"k": 2}
          ]
        }
        """;

    String evalExpr = "$.arr";
    RecordFleakData inputEvent = (RecordFleakData) loadFleakDataFromJsonString(inputEventStr);
    ScalarCommand.ProcessResult processResult = runEval(inputEvent, evalExpr);

    assertEquals(2, processResult.getOutput().size());
    assertEquals(
        toJsonString(List.of(FleakData.wrap(Map.of("k", 1)), FleakData.wrap(Map.of("k", 2)))),
        toJsonString(processResult.getOutput()));

    assertEquals(1, processResult.getFailureEvents().size());
    assertEquals(
        "failed to cast NumberPrimitiveFleakData(numberValue=1.0, numberType=LONG) into RecordFleakData",
        processResult.getFailureEvents().get(0).errorMessage());
  }

  @Test
  void namesTheInputEachOutputRecordCameFrom() {
    EvalCommand evalCommand =
        (EvalCommand) new EvalCommandFactory().createCommand("my_node_id", JOB_CONTEXT);
    evalCommand.parseAndValidateArg(
        Map.of("expression", "array(dict(n=$.n, part=1), dict(n=$.n, part=2))"));
    evalCommand.initialize(new MetricClientProvider.NoopMetricClientProvider());
    ScalarCommand.ProcessResult processResult =
        evalCommand.process(
            List.of(
                (RecordFleakData) FleakData.wrap(Map.of("n", 1)),
                (RecordFleakData) FleakData.wrap(Map.of("n", 2))),
            "test_user",
            evalCommand.getExecutionContext());

    assertEquals(4, processResult.getOutput().size());
    assertArrayEquals(new int[] {2, 2}, processResult.getOutputCountsByInput());
  }

  private void testEval(RecordFleakData inputEvent, String evalExpr, FleakData expected) {
    testEval(inputEvent, evalExpr, List.of((RecordFleakData) expected));
  }

  private void testEval(
      RecordFleakData inputEvent, String evalExpr, List<RecordFleakData> expected) {
    ScalarCommand.ProcessResult processResult = runEval(inputEvent, evalExpr);
    assertTrue(processResult.getFailureEvents().isEmpty());
    assertEquals(toJsonString(expected), toJsonString(processResult.getOutput()));
  }

  private ScalarCommand.ProcessResult runEval(RecordFleakData inputEvent, String evalExpr) {
    EvalCommand evalCommand =
        (EvalCommand) new EvalCommandFactory().createCommand("my_node_id", JOB_CONTEXT);
    evalCommand.parseAndValidateArg(Map.of("expression", evalExpr));
    evalCommand.initialize(new MetricClientProvider.NoopMetricClientProvider());
    var context = evalCommand.getExecutionContext();
    ScalarCommand.ProcessResult processResult =
        evalCommand.process(List.of(inputEvent), "test_user", context);
    System.out.println(
        processResult.getFailureEvents().stream().map(ErrorOutput::errorMessage).toList());
    System.out.println(toJsonString(processResult.getOutput()));
    return processResult;
  }

  @Test
  void aRecordTooDeepForTheStackFailsAloneInsteadOfEndingTheProcess() throws Throwable {
    // Deep enough to overflow a 1 MB stack whether or not the JIT has compiled the walk
    RecordFleakData deep = deepRecord(20_000);
    RecordFleakData normal = (RecordFleakData) loadFleakDataFromJsonString("{\"b\":2}");
    RunObserver observer = mock(RunObserver.class);
    when(observer.enabled()).thenReturn(true);
    // The outputs are a view that is only valid during the callback
    List<List<Object>> observed = new ArrayList<>();
    doAnswer(
            call -> {
              List<?> outputs = call.getArgument(2);
              observed.add(
                  List.of(call.getArgument(1) == deep, outputs.size(), call.getArgument(3)));
              return null;
            })
        .when(observer)
        .scalarResult(any(), any(), any(), anyBoolean());
    ScalarCommand.ProcessResult result =
        onGridStack(() -> evalAll(List.of(deep, normal), "dict_merge($, dict(a=1))", observer));
    assertEquals(
        List.of(Map.of("b", 2L, "a", 1L)),
        result.getOutput().stream().map(RecordFleakData::unwrap).toList());
    assertEquals(
        List.of("processing overflowed the stack; the record may nest too deeply"),
        result.getFailureEvents().stream().map(ErrorOutput::errorMessage).toList());
    assertArrayEquals(new int[] {0, 1}, result.getOutputCountsByInput());
    assertEquals(List.of(List.of(true, 0, true), List.of(false, 1, false)), observed);
  }

  @Test
  void recordsAtTheNestingLimitPassTheDeepFunctionsOnTheGridStack() throws Throwable {
    RecordFleakData limit = (RecordFleakData) loadFleakDataFromJsonString(deepJson(128));
    List<String> expressions =
        List.of(
            "dict_merge($, dict(a=1))",
            "dict_set($, 'k', 1)",
            "dict_remove($, 'k')",
            "dict(s=to_str($))",
            "dict(r=concat('a', $.d))",
            "dict(f=arr_flatten($.d))",
            "dict(i=in($.d, array($.d)))");
    for (String expression : expressions) {
      ScalarCommand.ProcessResult result = onGridStack(() -> evalAll(List.of(limit), expression));
      assertEquals(List.of(), result.getFailureEvents(), expression);
      assertEquals(1, result.getOutput().size(), expression);
    }
  }

  private static ScalarCommand.ProcessResult evalAll(
      List<RecordFleakData> events, String evalExpr) {
    return evalAll(events, evalExpr, null);
  }

  private static ScalarCommand.ProcessResult evalAll(
      List<RecordFleakData> events, String evalExpr, RunObserver observer) {
    EvalCommand evalCommand =
        (EvalCommand) new EvalCommandFactory().createCommand("my_node_id", JOB_CONTEXT);
    evalCommand.setRunObserver(observer);
    evalCommand.parseAndValidateArg(Map.of("expression", evalExpr));
    evalCommand.initialize(new MetricClientProvider.NoopMetricClientProvider());
    return evalCommand.process(events, "test_user", evalCommand.getExecutionContext());
  }
}
