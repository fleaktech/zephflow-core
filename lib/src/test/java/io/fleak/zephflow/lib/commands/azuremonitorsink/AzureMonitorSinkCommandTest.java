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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.api.structure.StringPrimitiveFleakData;
import io.fleak.zephflow.lib.TestUtils;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;

class AzureMonitorSinkCommandTest {

  @Test
  void asksEntraForTheTokenAndUploadsThroughTheSuppliedClient() throws Exception {
    HttpClient httpClient = mock();
    HttpResponse<String> token = mock();
    when(token.statusCode()).thenReturn(200);
    when(token.body()).thenReturn("{\"access_token\":\"token\"}");
    HttpResponse<String> accepted = mock();
    when(accepted.statusCode()).thenReturn(204);
    when(httpClient.send(any(), ArgumentMatchers.<HttpResponse.BodyHandler<String>>any()))
        .thenReturn(token, accepted);
    AzureMonitorSinkCommand command =
        (AzureMonitorSinkCommand)
            new AzureMonitorSinkCommandFactory(() -> httpClient)
                .createCommand("node", TestUtils.JOB_CONTEXT);
    command.parseAndValidateArg(
        Map.of(
            "tenantId", "tenant",
            "dceEndpoint", "https://dce.eastus.ingest.monitor.azure.com",
            "dcrImmutableId", "dcr-abc",
            "streamName", "Custom-Test_CL",
            "credentialId", "credential_2"));
    try {
      command.initialize(new MetricClientProvider.NoopMetricClientProvider());
      command.writeToSink(
          List.of(new RecordFleakData(Map.of("message", new StringPrimitiveFleakData("hello")))),
          "user",
          command.getExecutionContext());
    } finally {
      command.terminate();
    }

    ArgumentCaptor<HttpRequest> sent = ArgumentCaptor.forClass(HttpRequest.class);
    verify(httpClient, times(2)).send(sent.capture(), any());
    assertEquals(
        List.of(
            "POST https://login.microsoftonline.com/tenant/oauth2/v2.0/token",
            "POST https://dce.eastus.ingest.monitor.azure.com/dataCollectionRules/dcr-abc"
                + "/streams/Custom-Test_CL?api-version=2023-01-01"),
        sent.getAllValues().stream()
            .map(request -> request.method() + " " + request.uri())
            .toList());
  }
}
