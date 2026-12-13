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

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import com.google.common.base.Preconditions;
import io.fleak.zephflow.lib.commands.sink.DestinationErrors;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.apache.commons.lang3.StringUtils;

public class EntraIdTokenProvider {

  private static final String TOKEN_ENDPOINT_TEMPLATE =
      "https://login.microsoftonline.com/%s/oauth2/v2.0/token";

  private final String tenantId;
  private final String clientId;
  private final String clientSecret;
  private final String scope;
  private final HttpClient httpClient;

  private String cachedToken;

  public EntraIdTokenProvider(
      String tenantId, String clientId, String clientSecret, String scope, HttpClient httpClient) {
    this.tenantId = tenantId;
    this.clientId = clientId;
    this.clientSecret = clientSecret;
    this.scope = scope;
    this.httpClient = httpClient;
    Preconditions.checkArgument(StringUtils.isNotBlank(scope), "scope must not be blank");
  }

  public synchronized String getToken() throws Exception {
    if (cachedToken != null) {
      return cachedToken;
    }
    cachedToken = fetchToken();
    return cachedToken;
  }

  public synchronized void invalidate() {
    cachedToken = null;
  }

  private String fetchToken() throws Exception {
    String body =
        "grant_type=client_credentials"
            + "&client_id="
            + URLEncoder.encode(clientId, StandardCharsets.UTF_8)
            + "&client_secret="
            + URLEncoder.encode(clientSecret, StandardCharsets.UTF_8)
            + "&scope="
            + URLEncoder.encode(scope, StandardCharsets.UTF_8);

    HttpRequest request =
        HttpRequest.newBuilder()
            .uri(
                URI.create(
                    String.format(
                        TOKEN_ENDPOINT_TEMPLATE,
                        URLEncoder.encode(tenantId, StandardCharsets.UTF_8))))
            .header("Content-Type", "application/x-www-form-urlencoded")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .timeout(Duration.ofSeconds(30))
            .build();

    HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());

    JsonNode json = readJson(response.body());
    if (response.statusCode() != 200) {
      throw new IllegalStateException(
          DestinationErrors.describe(
              "Failed to obtain Entra ID token",
              DestinationErrors.errorCodeOrNull(json.path("error").textValue()),
              response.statusCode()));
    }
    String token = json.path("access_token").asText(null);
    if (token == null || token.isEmpty()) {
      throw new IllegalStateException("Entra ID token response has no access token");
    }
    return token;
  }

  /** The response as JSON, or an empty node when it is not JSON. Never quotes the response. */
  private static JsonNode readJson(String body) {
    try {
      JsonNode json = OBJECT_MAPPER.readTree(body);
      return json == null ? MissingNode.getInstance() : json;
    } catch (Exception notJson) {
      return MissingNode.getInstance();
    }
  }
}
