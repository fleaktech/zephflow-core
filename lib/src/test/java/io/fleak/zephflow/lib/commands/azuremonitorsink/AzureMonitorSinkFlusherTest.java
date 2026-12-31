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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.api.structure.StringPrimitiveFleakData;
import io.fleak.zephflow.lib.commands.azure.EntraIdTokenProvider;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.utils.LibraryExceptions;
import java.net.ConnectException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AzureMonitorSinkFlusherTest {

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints = {400, 401, 403, 429, 408, 500})
  void boundedNegativeReceiptIsDistinctFromUnknownOutcome(int status) throws Exception {
    when(mockTokenProvider.getToken()).thenReturn("token");
    when(mockResponse.statusCode()).thenReturn(status);
    when(mockResponse.body()).thenReturn("provider response");
    when(mockHttpClient.send(
            any(), org.mockito.ArgumentMatchers.<HttpResponse.BodyHandler<String>>any()))
        .thenReturn(mockResponse);
    var events = new SimpleSinkCommand.PreparedInputEvents<AzureMonitorSinkOutboundEvent>();
    events.add(
        new RecordFleakData(Map.of("msg", new StringPrimitiveFleakData("hello"))),
        new AzureMonitorSinkOutboundEvent("{}"));
    var result =
        flusher.flushBounded(
            events,
            Map.of(),
            new io.fleak.zephflow.api.execution.ExecutionHooks(() -> {}, mock(), Runnable::run));
    var outcome = result.boundedOutcome(1);
    boolean rejected = status < 500 && status != 408;
    assertEquals(1L, outcome.attemptedCount());
    assertEquals(rejected ? 1L : 0L, outcome.definiteFailureCount());
    assertEquals(rejected ? 0L : 1L, outcome.unknownCount());
    assertEquals(
        rejected
            ? io.fleak.zephflow.api.execution.EffectOutcome.Delivery.FAILED
            : io.fleak.zephflow.api.execution.EffectOutcome.Delivery.UNKNOWN,
        outcome.delivery());
    verify(mockHttpClient).send(any(), any());
  }

  private HttpClient mockHttpClient;
  private HttpResponse<String> mockResponse;
  private EntraIdTokenProvider mockTokenProvider;
  private AzureMonitorSinkFlusher flusher;

  @BeforeEach
  @SuppressWarnings("unchecked")
  void setUp() {
    mockHttpClient = mock(HttpClient.class);
    mockResponse = mock(HttpResponse.class);
    mockTokenProvider = mock(EntraIdTokenProvider.class);
    flusher =
        new AzureMonitorSinkFlusher(
            "https://my-dce.eastus.ingest.monitor.azure.com",
            "dcr-abc123",
            "Custom-ZephflowTest_CL",
            mockTokenProvider,
            mockHttpClient);
  }

  @Test
  void flush_emptyBatch_returnsZeroWithNoHttpCall() throws Exception {
    SimpleSinkCommand.PreparedInputEvents<AzureMonitorSinkOutboundEvent> events =
        new SimpleSinkCommand.PreparedInputEvents<>();

    SimpleSinkCommand.FlushResult result = flusher.flush(events, Map.of());

    assertEquals(0, result.successCount());
    assertTrue(result.errorOutputList().isEmpty());
    verifyNoInteractions(mockHttpClient);
  }

  @Test
  @SuppressWarnings("unchecked")
  void flush_204Response_countsSuccess() throws Exception {
    when(mockTokenProvider.getToken()).thenReturn("test-token");
    when(mockResponse.statusCode()).thenReturn(204);
    when(mockResponse.body()).thenReturn("");
    when(mockHttpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenReturn(mockResponse);

    SimpleSinkCommand.PreparedInputEvents<AzureMonitorSinkOutboundEvent> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    RecordFleakData record =
        new RecordFleakData(Map.of("msg", new StringPrimitiveFleakData("hello")));
    events.add(record, new AzureMonitorSinkOutboundEvent("{\"msg\":\"hello\"}"));

    SimpleSinkCommand.FlushResult result = flusher.flush(events, Map.of());

    assertEquals(1, result.successCount());
    assertTrue(result.errorOutputList().isEmpty());
    verify(mockHttpClient, times(1)).send(any(), any());
  }

  @Test
  @SuppressWarnings("unchecked")
  void flush_401_invalidatesTokenAndRetries_thenSucceeds() throws Exception {
    HttpResponse<String> unauthorizedResponse = mock(HttpResponse.class);
    when(unauthorizedResponse.statusCode()).thenReturn(401);
    when(unauthorizedResponse.body()).thenReturn("Unauthorized");

    when(mockTokenProvider.getToken()).thenReturn("stale-token").thenReturn("fresh-token");
    when(mockResponse.statusCode()).thenReturn(204);
    when(mockResponse.body()).thenReturn("");
    when(mockHttpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenReturn(unauthorizedResponse)
        .thenReturn(mockResponse);

    SimpleSinkCommand.PreparedInputEvents<AzureMonitorSinkOutboundEvent> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    RecordFleakData record =
        new RecordFleakData(Map.of("msg", new StringPrimitiveFleakData("hello")));
    events.add(record, new AzureMonitorSinkOutboundEvent("{\"msg\":\"hello\"}"));

    SimpleSinkCommand.FlushResult result = flusher.flush(events, Map.of());

    assertEquals(1, result.successCount());
    verify(mockTokenProvider).invalidate();
    verify(mockHttpClient, times(2)).send(any(), any());
  }

  @Test
  @SuppressWarnings("unchecked")
  void flush_401AfterRetry_returnsErrorPerEvent() throws Exception {
    when(mockTokenProvider.getToken()).thenReturn("stale-token").thenReturn("fresh-token");
    when(mockResponse.statusCode()).thenReturn(401);
    when(mockResponse.body()).thenReturn("Unauthorized");
    when(mockHttpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenReturn(mockResponse);

    SimpleSinkCommand.PreparedInputEvents<AzureMonitorSinkOutboundEvent> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    RecordFleakData record =
        new RecordFleakData(Map.of("msg", new StringPrimitiveFleakData("hello")));
    events.add(record, new AzureMonitorSinkOutboundEvent("{\"msg\":\"hello\"}"));

    SimpleSinkCommand.FlushResult result = flusher.flush(events, Map.of());

    assertEquals(0, result.successCount());
    assertEquals(1, result.errorOutputList().size());
    assertTrue(result.errorOutputList().get(0).errorMessage().contains("401"));
    verify(mockTokenProvider).invalidate();
  }

  @Test
  @SuppressWarnings("unchecked")
  void flush_503Response_returnsErrorPerEvent() throws Exception {
    when(mockTokenProvider.getToken()).thenReturn("test-token");
    when(mockResponse.statusCode()).thenReturn(503);
    when(mockResponse.body()).thenReturn("Service Unavailable");
    when(mockHttpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenReturn(mockResponse);

    SimpleSinkCommand.PreparedInputEvents<AzureMonitorSinkOutboundEvent> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    RecordFleakData record =
        new RecordFleakData(Map.of("msg", new StringPrimitiveFleakData("hello")));
    events.add(record, new AzureMonitorSinkOutboundEvent("{\"msg\":\"hello\"}"));

    SimpleSinkCommand.FlushResult result = flusher.flush(events, Map.of());

    assertEquals(0, result.successCount());
    assertEquals(1, result.errorOutputList().size());
    assertTrue(result.errorOutputList().stream().allMatch(ErrorOutput::destinationFailure));
    assertTrue(result.errorOutputList().get(0).errorMessage().contains("503"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void aFailedSendNamesNoHostInsteadOfTheClientsText() throws Exception {
    when(mockTokenProvider.getToken()).thenReturn("test-token");
    ConnectException clientFailure =
        LibraryExceptions.create(
            ConnectException.class,
            new Class<?>[] {String.class},
            "Connection refused: my-dce.eastus.ingest.monitor.azure.com/10.0.0.5:443");
    when(mockHttpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenAnswer(
            invocation -> {
              throw clientFailure;
            });

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0,
            0,
            List.of(ErrorOutput.undelivered(RECORD, "Failed to send events to Azure Monitor"))),
        flusher.flush(oneEvent(), Map.of()));
  }

  @Test
  void aTokenFailureKeepsTheTokenProvidersSentence() throws Exception {
    when(mockTokenProvider.getToken())
        .thenThrow(new IllegalStateException("Failed to obtain Entra ID token (HTTP 401)"));

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0,
            0,
            List.of(
                ErrorOutput.undelivered(
                    RECORD,
                    "Failed to send events to Azure Monitor: Failed to obtain Entra ID token"
                        + " (HTTP 401)"))),
        flusher.flush(oneEvent(), Map.of()));
  }

  @Test
  @SuppressWarnings("unchecked")
  void aRejectedRequestNamesTheErrorCodeInsteadOfTheResponseBody() throws Exception {
    when(mockTokenProvider.getToken()).thenReturn("test-token");
    when(mockResponse.statusCode()).thenReturn(400);
    when(mockResponse.body())
        .thenReturn(
            "{\"error\":{\"code\":\"InvalidStream\",\"message\":\"Stream Custom-X_CL is not"
                + " declared in rule dcr-abc123 at https://my-dce.eastus.ingest.monitor.azure.com\"}}");
    when(mockHttpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenReturn(mockResponse);

    assertEquals(
        new SimpleSinkCommand.FlushResult(
            0,
            0,
            List.of(
                new ErrorOutput(RECORD, "Azure Monitor request failed (InvalidStream, HTTP 400)"))),
        flusher.flush(oneEvent(), Map.of()));
  }

  private static final RecordFleakData RECORD =
      new RecordFleakData(Map.of("msg", new StringPrimitiveFleakData("hello")));

  private static SimpleSinkCommand.PreparedInputEvents<AzureMonitorSinkOutboundEvent> oneEvent() {
    SimpleSinkCommand.PreparedInputEvents<AzureMonitorSinkOutboundEvent> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    events.add(RECORD, new AzureMonitorSinkOutboundEvent("{\"msg\":\"hello\"}"));
    return events;
  }
}
