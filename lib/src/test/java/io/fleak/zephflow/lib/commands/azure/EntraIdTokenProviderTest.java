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
package io.fleak.zephflow.lib.commands.azure;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class EntraIdTokenProviderTest {

  private HttpClient mockHttpClient;
  private HttpResponse<String> mockResponse;
  private EntraIdTokenProvider provider;

  @BeforeEach
  @SuppressWarnings("unchecked")
  void setUp() {
    mockHttpClient = mock(HttpClient.class);
    mockResponse = mock(HttpResponse.class);
    provider =
        new EntraIdTokenProvider(
            "tenant-id",
            "client-id",
            "client-secret",
            "https://monitor.azure.com/.default",
            mockHttpClient);
  }

  @Test
  void getToken_fetchesAndCachesToken() throws Exception {
    when(mockResponse.statusCode()).thenReturn(200);
    when(mockResponse.body()).thenReturn("{\"access_token\":\"my-token\",\"expires_in\":3600}");
    when(mockHttpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenReturn(mockResponse);

    String token = provider.getToken();

    assertEquals("my-token", token);
    verify(mockHttpClient, times(1)).send(any(), any());
  }

  @Test
  void getToken_returnsCachedTokenOnSecondCall() throws Exception {
    when(mockResponse.statusCode()).thenReturn(200);
    when(mockResponse.body()).thenReturn("{\"access_token\":\"my-token\",\"expires_in\":3600}");
    when(mockHttpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenReturn(mockResponse);

    provider.getToken();
    provider.getToken();

    verify(mockHttpClient, times(1)).send(any(), any());
  }

  @Test
  void invalidate_clearsCache_forcesNewFetch() throws Exception {
    when(mockResponse.statusCode()).thenReturn(200);
    when(mockResponse.body()).thenReturn("{\"access_token\":\"my-token\",\"expires_in\":3600}");
    when(mockHttpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenReturn(mockResponse);

    provider.getToken();
    provider.invalidate();
    provider.getToken();

    verify(mockHttpClient, times(2)).send(any(), any());
  }

  @Test
  @SuppressWarnings("unchecked")
  void aRefusedTokenRequestNamesTheErrorCodeInsteadOfTheResponseBody() throws Exception {
    when(mockResponse.statusCode()).thenReturn(401);
    when(mockResponse.body())
        .thenReturn(
            "{\"error\":\"invalid_client\",\"error_description\":\"AADSTS7000215: Invalid"
                + " client secret provided for app client-id in tenant tenant-id. Trace ID:"
                + " 0f1e2d\"}");
    when(mockHttpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenReturn(mockResponse);

    IllegalStateException failure =
        assertThrows(IllegalStateException.class, () -> provider.getToken());

    assertEquals(
        "Failed to obtain Entra ID token (invalid_client, HTTP 401)", failure.getMessage());
  }

  @Test
  @SuppressWarnings("unchecked")
  void anErrorFieldThatIsNotACodeIsLeftOut() throws Exception {
    when(mockResponse.statusCode()).thenReturn(400);
    when(mockResponse.body())
        .thenReturn("{\"error\":\"Blocked by proxy at https://proxy.corp.example/login\"}");
    when(mockHttpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenReturn(mockResponse);

    IllegalStateException failure =
        assertThrows(IllegalStateException.class, () -> provider.getToken());

    assertEquals("Failed to obtain Entra ID token (HTTP 400)", failure.getMessage());
  }

  @Test
  @SuppressWarnings("unchecked")
  void aTokenResponseWithoutATokenQuotesNoneOfItsBody() throws Exception {
    when(mockResponse.statusCode()).thenReturn(200);
    when(mockResponse.body()).thenReturn("{\"token_type\":\"Bearer\",\"tenant\":\"tenant-id\"}");
    when(mockHttpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenReturn(mockResponse);

    IllegalStateException failure =
        assertThrows(IllegalStateException.class, () -> provider.getToken());

    assertEquals("Entra ID token response has no access token", failure.getMessage());
  }
}
