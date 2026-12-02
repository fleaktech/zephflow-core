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
package io.fleak.zephflow.lib.commands.splunksource;

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;

import com.fasterxml.jackson.databind.JsonNode;
import com.splunk.Event;
import com.splunk.ResultsReaderJson;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import io.fleak.zephflow.lib.utils.TrustAllManager;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

/**
 * The Splunk management API calls of the Splunk source, over an HTTP client of its own. The
 * certificate setting goes into that client's SSLContext only: no JVM-wide TLS default and no
 * static Splunk SDK setting is read or changed. Redirects are not followed, so the credential never
 * goes to another host. A failure names the step and the status, never what Splunk answered.
 */
@Slf4j
final class SplunkSearchClient implements AutoCloseable {

  private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(30);
  private static final String JOBS_PATH = "/services/search/jobs";

  /** Whether the job is done, and how many results it has once it is. */
  record JobStatus(boolean done, long resultCount) {}

  private final URI base;
  private final HttpClient httpClient;
  private String sessionKey;

  private SplunkSearchClient(URI base, HttpClient httpClient) {
    this.base = base;
    this.httpClient = httpClient;
  }

  /**
   * Logs in with the credential and returns the client holding the session.
   *
   * @param validateCertificates whether the server certificate and host name are checked, for this
   *     client's connections only
   */
  static SplunkSearchClient connect(
      String splunkUrl, boolean validateCertificates, UsernamePasswordCredential credential)
      throws IOException, InterruptedException {
    SplunkSearchClient client =
        new SplunkSearchClient(
            base(splunkUrl),
            HttpClient.newBuilder()
                .connectTimeout(CONNECT_TIMEOUT)
                .followRedirects(HttpClient.Redirect.NEVER)
                .sslContext(sslContext(validateCertificates))
                .build());
    try {
      client.login(credential);
      return client;
    } catch (IOException | InterruptedException | RuntimeException failure) {
      client.close();
      throw failure;
    }
  }

  /** The scheme, host and port of the URL; its path is not used. */
  static URI base(String splunkUrl) {
    URI url = URI.create(splunkUrl);
    return URI.create(
        url.getScheme() + "://" + url.getHost() + (url.getPort() < 0 ? "" : ":" + url.getPort()));
  }

  /** Creates a search job and returns its id. */
  String createJob(String search, String earliestTime, String latestTime)
      throws IOException, InterruptedException {
    Map<String, String> form = new LinkedHashMap<>();
    form.put("search", search);
    if (StringUtils.isNotBlank(earliestTime)) {
      form.put("earliest_time", earliestTime);
    }
    if (StringUtils.isNotBlank(latestTime)) {
      form.put("latest_time", latestTime);
    }
    form.put("output_mode", "json");
    String sid = json(post(JOBS_PATH, form), "creating the search job").path("sid").asText("");
    if (sid.isEmpty()) {
      throw new SplunkSourceFetcherError(
          "Splunk answered creating the search job without a job id.");
    }
    return sid;
  }

  JobStatus jobStatus(String sid) throws IOException, InterruptedException {
    JsonNode content =
        json(get(jobPath(sid), Map.of("output_mode", "json")), "checking the search job")
            .path("entry")
            .path(0)
            .path("content");
    return new JobStatus(
        content.path("isDone").asBoolean(false), content.path("resultCount").asLong(0));
  }

  /** Reads up to {@code count} results from {@code offset}, flattened by the Splunk SDK reader. */
  List<Map<String, String>> results(String sid, int offset, int count)
      throws IOException, InterruptedException {
    Map<String, String> query = new LinkedHashMap<>();
    query.put("offset", String.valueOf(offset));
    query.put("count", String.valueOf(count));
    query.put("output_mode", "json");
    HttpResponse<InputStream> response = get(jobPath(sid) + "/results", query);
    try (InputStream body = requireSuccess(response, "reading the search results")) {
      ResultsReaderJson reader = new ResultsReaderJson(body);
      List<Map<String, String>> results = new ArrayList<>();
      for (Event event = reader.getNextEvent(); event != null; event = reader.getNextEvent()) {
        results.add(new HashMap<>(event));
      }
      return results;
    }
  }

  /** Cancels the job; a job Splunk no longer knows counts as cancelled. */
  void cancel(String sid) throws IOException, InterruptedException {
    HttpResponse<InputStream> response =
        post(jobPath(sid) + "/control", Map.of("action", "cancel", "output_mode", "json"));
    if (response.statusCode() == 404) {
      response.body().close();
      return;
    }
    requireSuccess(response, "cancelling the search job").close();
  }

  /** Drops the session and stops the HTTP client's threads. */
  @Override
  public void close() {
    sessionKey = null;
    httpClient.close();
  }

  private void login(UsernamePasswordCredential credential)
      throws IOException, InterruptedException {
    Map<String, String> form = new LinkedHashMap<>();
    form.put("username", credential.getUsername());
    form.put("password", credential.getPassword());
    form.put("output_mode", "json");
    sessionKey =
        json(post("/services/auth/login", form), "the login").path("sessionKey").asText("");
    if (sessionKey.isEmpty()) {
      throw new SplunkSourceFetcherError("Splunk answered the login without a session key.");
    }
  }

  private static String jobPath(String sid) {
    return JOBS_PATH + "/" + URLEncoder.encode(sid, StandardCharsets.UTF_8);
  }

  private HttpResponse<InputStream> post(String path, Map<String, String> form)
      throws IOException, InterruptedException {
    return send(
        request(path, "")
            .header("Content-Type", "application/x-www-form-urlencoded")
            .POST(HttpRequest.BodyPublishers.ofString(encode(form))));
  }

  private HttpResponse<InputStream> get(String path, Map<String, String> query)
      throws IOException, InterruptedException {
    return send(request(path, "?" + encode(query)).GET());
  }

  private HttpRequest.Builder request(String path, String query) {
    HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(base + path + query));
    if (sessionKey != null) {
      request.header("Authorization", "Splunk " + sessionKey);
    }
    return request;
  }

  private HttpResponse<InputStream> send(HttpRequest.Builder request)
      throws IOException, InterruptedException {
    return httpClient.send(request.build(), HttpResponse.BodyHandlers.ofInputStream());
  }

  private static JsonNode json(HttpResponse<InputStream> response, String step) throws IOException {
    try (InputStream body = requireSuccess(response, step)) {
      return OBJECT_MAPPER.readTree(body);
    }
  }

  /** The body of a 2xx answer; any other answer is closed unread and fails with its status. */
  private static InputStream requireSuccess(HttpResponse<InputStream> response, String step)
      throws IOException {
    int status = response.statusCode();
    if (status / 100 == 2) {
      return response.body();
    }
    response.body().close();
    if (status / 100 == 3) {
      throw new SplunkSourceFetcherError(
          "Splunk answered "
              + step
              + " with a redirect (HTTP "
              + status
              + "), which is not followed.");
    }
    if (status == 401) {
      throw new SplunkSourceFetcherError("Splunk refused the username or password (HTTP 401).");
    }
    throw new SplunkSourceFetcherError("Splunk answered " + step + " with HTTP " + status + ".");
  }

  private static String encode(Map<String, String> parameters) {
    return parameters.entrySet().stream()
        .map(
            parameter ->
                URLEncoder.encode(parameter.getKey(), StandardCharsets.UTF_8)
                    + "="
                    + URLEncoder.encode(parameter.getValue(), StandardCharsets.UTF_8))
        .collect(Collectors.joining("&"));
  }

  /**
   * A context of this client's own. With checks on it trusts what the JVM's trust store trusts,
   * without reading a default context someone else may have replaced.
   */
  private static SSLContext sslContext(boolean validateCertificates) {
    try {
      SSLContext context = SSLContext.getInstance("TLS");
      if (validateCertificates) {
        context.init(null, null, null);
        return context;
      }
      context.init(null, new TrustManager[] {new TrustAllManager()}, null);
      return context;
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("Failed to set up TLS for the Splunk source", e);
    }
  }
}
