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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.splunk.Event;
import com.splunk.ResultsReaderJson;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import io.fleak.zephflow.lib.utils.TrustAllManager;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

/**
 * The Splunk management API calls of the Splunk source. Every connection gets the source's own
 * socket factory and host name verifier: no JVM-wide TLS default and no static Splunk SDK setting
 * is read or changed. Redirects are not followed, so the credential never goes to another host.
 * Every call has a connect and a read timeout. A failure names the step and the status, never what
 * Splunk answered.
 *
 * <p>As Splunk SDK 1.9.5 does, the client asks {@code /services/server/info} after the login and
 * uses the {@code search/v2/jobs} API, with results by POST, on Splunk Enterprise 9.0.2 and Splunk
 * Cloud 9.0.2209 and later, and {@code search/jobs} before.
 */
@Slf4j
final class SplunkSearchClient implements AutoCloseable {

  private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(30);
  private static final Duration READ_TIMEOUT = Duration.ofSeconds(60);
  private static final String LEGACY_JOBS_PATH = "/services/search/jobs";
  private static final String V2_JOBS_PATH = "/services/search/v2/jobs";

  /** Opens the connection of one call; other than the plain one only for tests. */
  @FunctionalInterface
  interface ConnectionOpener {
    HttpURLConnection open(URL url) throws IOException;
  }

  /**
   * Whether the job is done or failed, and how many results it has once it is done; -1 when Splunk
   * does not say.
   */
  record JobStatus(boolean done, boolean failed, long resultCount) {}

  private final String base;
  private final SSLSocketFactory socketFactory;
  private final boolean validateCertificates;
  private final Duration readTimeout;
  private final ConnectionOpener opener;
  private String sessionKey;
  private boolean v2SearchApi;

  private SplunkSearchClient(
      String base,
      SSLSocketFactory socketFactory,
      boolean validateCertificates,
      Duration readTimeout,
      ConnectionOpener opener) {
    this.base = base;
    this.socketFactory = socketFactory;
    this.validateCertificates = validateCertificates;
    this.readTimeout = readTimeout;
    this.opener = opener;
  }

  /**
   * Logs in with the credential and returns the client holding the session.
   *
   * @param validateCertificates whether the server certificate and host name are checked, for this
   *     client's connections only
   */
  static SplunkSearchClient connect(
      String splunkUrl, boolean validateCertificates, UsernamePasswordCredential credential)
      throws IOException {
    return connect(splunkUrl, validateCertificates, credential, READ_TIMEOUT);
  }

  static SplunkSearchClient connect(
      String splunkUrl,
      boolean validateCertificates,
      UsernamePasswordCredential credential,
      Duration readTimeout)
      throws IOException {
    return connect(
        splunkUrl,
        credential,
        socketFactory(validateCertificates),
        validateCertificates,
        readTimeout);
  }

  /**
   * @param socketFactory the TLS sockets of every connection
   * @param validateCertificates whether a host name the certificate does not name is refused
   */
  static SplunkSearchClient connect(
      String splunkUrl,
      UsernamePasswordCredential credential,
      SSLSocketFactory socketFactory,
      boolean validateCertificates,
      Duration readTimeout)
      throws IOException {
    return connect(
        splunkUrl,
        credential,
        socketFactory,
        validateCertificates,
        readTimeout,
        url -> (HttpURLConnection) url.openConnection());
  }

  static SplunkSearchClient connect(
      String splunkUrl,
      UsernamePasswordCredential credential,
      SSLSocketFactory socketFactory,
      boolean validateCertificates,
      Duration readTimeout,
      ConnectionOpener opener)
      throws IOException {
    SplunkSearchClient client =
        new SplunkSearchClient(
            base(splunkUrl), socketFactory, validateCertificates, readTimeout, opener);
    client.login(credential);
    client.v2SearchApi = client.hasV2SearchApi();
    return client;
  }

  /**
   * The scheme, host and port of the URL, read as the source's validator reads it, so that a host
   * such as {@code splunk_local} stays as it is; its path is not used.
   *
   * @throws SplunkSourceFetcherError when the URL has no host
   */
  static String base(String splunkUrl) {
    URL url;
    try {
      url = new URL(splunkUrl);
    } catch (MalformedURLException invalid) {
      throw new SplunkSourceFetcherError("The Splunk URL is not a URL.");
    }
    if (StringUtils.isBlank(url.getHost())) {
      throw new SplunkSourceFetcherError("The Splunk URL has no host.");
    }
    return url.getProtocol()
        + "://"
        + url.getHost()
        + (url.getPort() < 0 ? "" : ":" + url.getPort());
  }

  /** Creates a search job and returns its id. */
  String createJob(String search, String earliestTime, String latestTime) throws IOException {
    Map<String, String> form = new LinkedHashMap<>();
    form.put("search", search);
    if (StringUtils.isNotBlank(earliestTime)) {
      form.put("earliest_time", earliestTime);
    }
    if (StringUtils.isNotBlank(latestTime)) {
      form.put("latest_time", latestTime);
    }
    form.put("output_mode", "json");
    String sid =
        json(send("POST", jobsPath(), form), "creating the search job").path("sid").asText("");
    if (sid.isEmpty()) {
      throw new SplunkSourceFetcherError(
          "Splunk answered creating the search job without a job id.");
    }
    return sid;
  }

  JobStatus jobStatus(String sid) throws IOException {
    JsonNode content =
        json(send("GET", jobPath(sid), Map.of("output_mode", "json")), "checking the search job")
            .path("entry")
            .path(0)
            .path("content");
    JsonNode resultCount = content.path("resultCount");
    return new JobStatus(
        flag(content.path("isDone")),
        flag(content.path("isFailed")) || "FAILED".equals(content.path("dispatchState").asText()),
        resultCount.isNumber() || resultCount.isTextual() && resultCount.asText().matches("\\d+")
            ? resultCount.asLong()
            : -1);
  }

  /**
   * A flag Splunk may give as a boolean, a number or the text {@code 1}, {@code 0} or {@code true}.
   */
  private static boolean flag(JsonNode value) {
    if (value.isBoolean()) {
      return value.booleanValue();
    }
    if (value.isNumber()) {
      return value.asLong() != 0;
    }
    String text = value.asText("").trim();
    return text.equals("1") || text.equalsIgnoreCase("true");
  }

  /**
   * Reads up to {@code count} results from {@code offset}, flattened by the Splunk SDK reader. A
   * value that is not text is read as its text first, since the reader reads text only. Null when
   * Splunk answers without content.
   */
  List<Map<String, String>> results(String sid, int offset, int count) throws IOException {
    Map<String, String> parameters = new LinkedHashMap<>();
    parameters.put("offset", String.valueOf(offset));
    parameters.put("count", String.valueOf(count));
    parameters.put("output_mode", "json");
    parameters.put("segmentation", "none");
    byte[] body =
        body(
            send(v2SearchApi ? "POST" : "GET", jobPath(sid) + "/results", parameters),
            "reading the search results");
    if (body.length == 0) {
      return null;
    }
    byte[] page = textValues(body);
    try {
      ResultsReaderJson reader = new ResultsReaderJson(new ByteArrayInputStream(page));
      List<Map<String, String>> results = new ArrayList<>();
      for (Event event = reader.getNextEvent(); event != null; event = reader.getNextEvent()) {
        results.add(new HashMap<>(event));
      }
      return results;
    } catch (IOException | RuntimeException unreadable) {
      throw new SplunkSourceFetcherError(
          "Splunk answered reading the search results with results that cannot be read ("
              + unreadable.getClass().getSimpleName()
              + ").");
    }
  }

  /** Cancels the job; a job Splunk no longer knows counts as cancelled. */
  void cancel(String sid) throws IOException {
    HttpURLConnection connection =
        send("POST", jobPath(sid) + "/control", Map.of("action", "cancel", "output_mode", "json"));
    int status;
    try {
      status = connection.getResponseCode();
    } catch (IOException | RuntimeException failed) {
      connection.disconnect();
      throw failed;
    }
    if (status == 404) {
      connection.disconnect();
      return;
    }
    body(connection, "cancelling the search job");
  }

  /** Drops the session; the client holds no other resource. */
  @Override
  public void close() {
    sessionKey = null;
  }

  private void login(UsernamePasswordCredential credential) throws IOException {
    Map<String, String> form = new LinkedHashMap<>();
    form.put("username", credential.getUsername());
    form.put("password", credential.getPassword());
    form.put("output_mode", "json");
    String key =
        json(send("POST", "/services/auth/login", form), "the login").path("sessionKey").asText("");
    if (key.isEmpty()) {
      throw new SplunkSourceFetcherError("Splunk answered the login without a session key.");
    }
    if (!key.chars().allMatch(character -> character > ' ' && character < 0x7f)) {
      throw new SplunkSourceFetcherError(
          "Splunk answered the login with a session key that cannot be sent.");
    }
    sessionKey = key;
  }

  /** Whether the server has the v2 search API, as Splunk SDK 1.9.5 decides it. */
  private boolean hasV2SearchApi() throws IOException {
    JsonNode content =
        json(send("GET", "/services/server/info", Map.of("output_mode", "json")), "the server info")
            .path("entry")
            .path(0)
            .path("content");
    return searchApiIsV2(
        content.path("version").asText(null), content.path("instance_type").asText(null));
  }

  /**
   * Whether a server of this version and instance type has the v2 search API: Splunk Cloud from
   * 9.0.2209, Splunk Enterprise from 9.0.2, as Splunk SDK 1.9.5 decides; a server that names no
   * instance type is Enterprise, as for the SDK. Without a version the legacy API, which every
   * version has, is the safe choice.
   */
  static boolean searchApiIsV2(String version, String instanceType) {
    if (StringUtils.isBlank(version)) {
      return false;
    }
    return "cloud".equalsIgnoreCase(StringUtils.trimToEmpty(instanceType))
        ? versionAtLeast(version, "9.0.2209")
        : versionAtLeast(version, "9.0.2");
  }

  /**
   * Compares dotted versions part by part as numbers, after blanks and a leading {@code v}; each
   * part counts by its leading digits, and a missing or unreadable part counts as 0.
   */
  static boolean versionAtLeast(String version, String least) {
    String[] parts = StringUtils.removeStartIgnoreCase(version.trim(), "v").split("\\.");
    String[] leastParts = least.split("\\.");
    for (int index = 0; index < Math.max(parts.length, leastParts.length); index++) {
      long part = index < parts.length ? leadingNumber(parts[index]) : 0;
      long leastPart = index < leastParts.length ? leadingNumber(leastParts[index]) : 0;
      if (part != leastPart) {
        return part > leastPart;
      }
    }
    return true;
  }

  private static long leadingNumber(String part) {
    int end = 0;
    while (end < part.length() && end < 18 && Character.isDigit(part.charAt(end))) {
      end++;
    }
    return end == 0 ? 0 : Long.parseLong(part.substring(0, end));
  }

  private String jobsPath() {
    return v2SearchApi ? V2_JOBS_PATH : LEGACY_JOBS_PATH;
  }

  private String jobPath(String sid) {
    return jobsPath() + "/" + URLEncoder.encode(sid, StandardCharsets.UTF_8);
  }

  private HttpURLConnection send(String method, String path, Map<String, String> parameters)
      throws IOException {
    String encoded = encode(parameters);
    boolean get = method.equals("GET");
    HttpURLConnection connection = opener.open(new URL(base + path + (get ? "?" + encoded : "")));
    if (connection instanceof HttpsURLConnection https) {
      https.setSSLSocketFactory(socketFactory);
      // With checks off the context's trust manager checks neither the chain nor the host name.
      if (validateCertificates) {
        https.setHostnameVerifier((host, session) -> false);
      }
    }
    connection.setInstanceFollowRedirects(false);
    connection.setUseCaches(false);
    connection.setConnectTimeout((int) CONNECT_TIMEOUT.toMillis());
    connection.setReadTimeout((int) readTimeout.toMillis());
    connection.setRequestMethod(method);
    if (sessionKey != null) {
      connection.setRequestProperty("Authorization", "Splunk " + sessionKey);
    }
    if (!get) {
      byte[] form = encoded.getBytes(StandardCharsets.UTF_8);
      connection.setDoOutput(true);
      connection.setRequestProperty("Content-Type", "application/x-www-form-urlencoded");
      connection.setFixedLengthStreamingMode(form.length);
      try (OutputStream out = connection.getOutputStream()) {
        out.write(form);
      } catch (IOException | RuntimeException failed) {
        connection.disconnect();
        throw failed;
      }
    }
    return connection;
  }

  private static JsonNode json(HttpURLConnection connection, String step) throws IOException {
    byte[] body = body(connection, step);
    if (body.length == 0) {
      return OBJECT_MAPPER.missingNode();
    }
    try {
      return OBJECT_MAPPER.readTree(body);
    } catch (JsonProcessingException unreadable) {
      throw new SplunkSourceFetcherError(
          "Splunk answered " + step + " with something other than JSON.");
    }
  }

  /** The body of a 2xx answer; any other answer is discarded unread and fails with its status. */
  private static byte[] body(HttpURLConnection connection, String step) throws IOException {
    try {
      int status = connection.getResponseCode();
      if (status / 100 == 2) {
        try (InputStream body = connection.getInputStream()) {
          return body.readAllBytes();
        }
      }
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
    } finally {
      connection.disconnect();
    }
  }

  /**
   * The page with every value of its results that is not text turned into its text and every null
   * left out: the Splunk SDK reader never returns on a number, a boolean or a null.
   */
  private static byte[] textValues(byte[] page) {
    JsonNode tree;
    try {
      tree = OBJECT_MAPPER.readTree(page);
    } catch (IOException unreadable) {
      throw new SplunkSourceFetcherError(
          "Splunk answered reading the search results with something other than JSON.");
    }
    if (!(tree.path("results") instanceof ArrayNode results)) {
      return page;
    }
    for (JsonNode result : results) {
      if (result instanceof ObjectNode row) {
        textValues(row);
      }
    }
    try {
      return OBJECT_MAPPER.writeValueAsBytes(tree);
    } catch (JsonProcessingException unwritable) {
      throw new IllegalStateException(unwritable);
    }
  }

  /**
   * Turns every value of the row into text the Splunk SDK reader reads as one value: a number or a
   * boolean into its text, an object into its JSON text, and a list into a list of such texts. The
   * reader never returns on a nested list or object inside a list, and splits a row at an object.
   */
  private static void textValues(ObjectNode row) {
    for (Iterator<Map.Entry<String, JsonNode>> fields = row.fields(); fields.hasNext(); ) {
      Map.Entry<String, JsonNode> field = fields.next();
      JsonNode value = field.getValue();
      if (value.isNull()) {
        fields.remove();
      } else if (value instanceof ArrayNode array) {
        ArrayNode texts = row.arrayNode();
        array.forEach(
            element -> {
              if (!element.isNull()) {
                texts.add(text(element));
              }
            });
        field.setValue(texts);
      } else if (!value.isTextual()) {
        field.setValue(row.textNode(text(value)));
      }
    }
  }

  private static String text(JsonNode value) {
    return value.isContainerNode() ? value.toString() : value.asText();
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
   * The socket factory of this client's own context. With checks on it trusts what the JVM's trust
   * store trusts, without reading a default context someone else may have replaced.
   */
  private static SSLSocketFactory socketFactory(boolean validateCertificates) {
    try {
      SSLContext context = SSLContext.getInstance("TLSv1.3");
      if (validateCertificates) {
        context.init(null, null, null);
        return context.getSocketFactory();
      }
      context.init(null, new TrustManager[] {new TrustAllManager()}, null);
      return context.getSocketFactory();
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("Failed to set up TLS for the Splunk source", e);
    }
  }
}
