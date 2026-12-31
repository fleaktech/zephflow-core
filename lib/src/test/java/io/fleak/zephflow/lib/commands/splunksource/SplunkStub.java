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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

/**
 * The part of the Splunk management API the Splunk source uses, over HTTPS on 127.0.0.1, by default
 * with a self-signed certificate that names {@code splunk-hec.invalid}, not the host the source
 * dials. It serves the search API of its version only: {@code search/v2/jobs}, with results by
 * POST, from Enterprise 9.0.2 and Cloud 9.0.2209, and {@code search/jobs} before, as Splunk
 * disables the legacy results endpoint on the newer versions. Every answer that is not a success
 * carries {@link #BODY_MARKER}.
 */
final class SplunkStub implements AutoCloseable {

  static final String USERNAME = "splunk-user";
  static final String PASSWORD = "splunk-password";
  static final String SESSION_KEY = "session-key-1";
  static final String SID = "sid-1";
  static final String BODY_MARKER = "stub-body-marker";

  /** One request the stub answered: method, path, query and form parameters. */
  record Request(String method, String path, Map<String, String> parameters) {}

  private final HttpsServer server;
  private final List<String> results;
  private final int pollsBeforeDone;
  private final AtomicInteger polls = new AtomicInteger();
  private final List<Request> requests = new CopyOnWriteArrayList<>();
  private volatile String version = "10.2.0";
  private volatile String instanceType = "enterprise";
  private volatile String username = USERNAME;
  private volatile String password = PASSWORD;
  private volatile int loginStatus = 200;
  private volatile String loginBody;
  private volatile int cancelStatus = 200;
  private volatile boolean jobFailed;
  private volatile boolean firstStatusWithoutContent;
  private volatile long statusStallMillis;
  private volatile long cancelStallMillis;
  private volatile String doneStatusContent;
  private volatile int expiredFromOffset = Integer.MAX_VALUE;
  private volatile int emptyFromOffset = Integer.MAX_VALUE;
  private volatile boolean emptyWithoutContent;
  private final AtomicInteger emptyPages = new AtomicInteger();

  /**
   * @param results the results of the job, each a JSON object
   * @param pollsBeforeDone how many status checks answer that the job is still running
   */
  SplunkStub(List<String> results, int pollsBeforeDone) throws Exception {
    this(results, pollsBeforeDone, selfSignedForAnotherHost());
  }

  SplunkStub(List<String> results, int pollsBeforeDone, SSLContext serverContext)
      throws IOException {
    this.results = results;
    this.pollsBeforeDone = pollsBeforeDone;
    server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.setHttpsConfigurator(new HttpsConfigurator(serverContext));
    server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    server.createContext("/", this::handle);
    server.start();
  }

  /** The URL the source is given: {@code https://localhost:<port>}. */
  String url() {
    return "https://localhost:" + server.getAddress().getPort();
  }

  List<Request> requests() {
    return List.copyOf(requests);
  }

  /** The version and instance type {@code /services/server/info} names. */
  SplunkStub runningVersion(String version, String instanceType) {
    this.version = version;
    this.instanceType = instanceType;
    return this;
  }

  SplunkStub acceptingCredential(String username, String password) {
    this.username = username;
    this.password = password;
    return this;
  }

  /** Answers the login with this status, and a redirect elsewhere for a 3xx status. */
  void answerLoginWith(int status) {
    loginStatus = status;
  }

  /** Answers the login with this body and status 200. */
  void answerLoginWithBody(String body) {
    loginBody = body;
  }

  void answerCancelWith(int status) {
    cancelStatus = status;
  }

  /** Every status check says the job failed. */
  void failTheJob() {
    jobFailed = true;
  }

  /** The first status check is answered with 204 and no body. */
  void answerTheFirstStatusWithoutContent() {
    firstStatusWithoutContent = true;
  }

  /** Answers a status check of the done job with these fields of its content. */
  void answerDoneStatusWith(String content) {
    doneStatusContent = content;
  }

  /** Answers for the results from this offset on as for a job Splunk no longer knows. */
  void expireTheJobAt(int offset) {
    expiredFromOffset = offset;
  }

  /** Answers with no results from this offset on: with an empty page, or with 204 and no body. */
  void answerWithoutResults(int fromOffset, int times, boolean withoutContent) {
    emptyFromOffset = fromOffset;
    emptyPages.set(times);
    emptyWithoutContent = withoutContent;
  }

  void stallStatusFor(long millis) {
    statusStallMillis = millis;
  }

  void stallCancelFor(long millis) {
    cancelStallMillis = millis;
  }

  /** The base path of the jobs, as the version serves them. */
  String jobsPath() {
    return v2() ? "/services/search/v2/jobs" : "/services/search/jobs";
  }

  private boolean v2() {
    return "cloud".equalsIgnoreCase(instanceType)
        ? atLeast(version, "9.0.2209")
        : atLeast(version, "9.0.2");
  }

  private static boolean atLeast(String version, String least) {
    String[] parts = version.split("\\.");
    String[] leastParts = least.split("\\.");
    for (int index = 0; index < Math.max(parts.length, leastParts.length); index++) {
      int part = index < parts.length ? Integer.parseInt(parts[index]) : 0;
      int leastPart = index < leastParts.length ? Integer.parseInt(leastParts[index]) : 0;
      if (part != leastPart) {
        return part > leastPart;
      }
    }
    return true;
  }

  private void handle(HttpExchange exchange) throws IOException {
    try (exchange) {
      String path = exchange.getRequestURI().getPath();
      Map<String, String> parameters = parameters(exchange);
      requests.add(new Request(exchange.getRequestMethod(), path, parameters));
      if (path.equals("/services/auth/login")) {
        login(exchange, parameters);
        return;
      }
      if (!("Splunk " + SESSION_KEY)
          .equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
        answer(exchange, 401, BODY_MARKER);
        return;
      }
      String jobPath = jobsPath() + "/" + SID;
      String method = exchange.getRequestMethod();
      if (path.equals("/services/server/info")) {
        answer(
            exchange,
            200,
            "{\"entry\":[{\"content\":{\"version\":\""
                + version
                + "\",\"instance_type\":\""
                + instanceType
                + "\"}}]}");
      } else if (path.equals(jobsPath()) && method.equals("POST")) {
        answer(exchange, 201, "{\"sid\":\"" + SID + "\"}");
      } else if (path.equals(jobPath) && method.equals("GET")) {
        status(exchange);
      } else if (path.equals(jobPath + "/results") && method.equals(v2() ? "POST" : "GET")) {
        if (Integer.parseInt(parameters.get("offset")) >= emptyFromOffset
            && emptyPages.getAndDecrement() > 0) {
          if (emptyWithoutContent) {
            exchange.sendResponseHeaders(204, -1);
          } else {
            answer(exchange, 200, "{\"preview\":false,\"results\":[]}");
          }
          return;
        }
        boolean expired = Integer.parseInt(parameters.get("offset")) >= expiredFromOffset;
        answer(exchange, expired ? 404 : 200, expired ? BODY_MARKER : page(parameters));
      } else if (path.equals(jobPath + "/control") && method.equals("POST")) {
        sleep(cancelStallMillis);
        answer(exchange, cancelStatus, cancelStatus == 200 ? "{}" : BODY_MARKER);
      } else {
        answer(exchange, 404, BODY_MARKER);
      }
    }
  }

  private void status(HttpExchange exchange) throws IOException {
    sleep(statusStallMillis);
    int poll = polls.incrementAndGet();
    if (firstStatusWithoutContent && poll == 1) {
      exchange.sendResponseHeaders(204, -1);
      return;
    }
    boolean done = poll > pollsBeforeDone;
    if (done && doneStatusContent != null) {
      answer(exchange, 200, "{\"entry\":[{\"content\":{" + doneStatusContent + "}}]}");
      return;
    }
    String content =
        jobFailed
            ? "\"isDone\":false,\"isFailed\":true,\"dispatchState\":\"FAILED\",\"resultCount\":0"
            : "\"isDone\":"
                + done
                + ",\"isFailed\":false,\"dispatchState\":\""
                + (done ? "DONE" : "RUNNING")
                + "\",\"resultCount\":"
                + (done ? results.size() : 0);
    answer(exchange, 200, "{\"entry\":[{\"content\":{" + content + "}}]}");
  }

  private void login(HttpExchange exchange, Map<String, String> parameters) throws IOException {
    if (loginStatus / 100 == 3) {
      exchange
          .getResponseHeaders()
          .add("Location", "https://elsewhere.invalid/services/auth/login");
      answer(exchange, loginStatus, BODY_MARKER);
      return;
    }
    if (loginBody != null) {
      answer(exchange, 200, loginBody);
      return;
    }
    boolean known =
        username.equals(parameters.get("username")) && password.equals(parameters.get("password"));
    if (loginStatus != 200 || !known) {
      answer(exchange, loginStatus != 200 ? loginStatus : 401, BODY_MARKER);
      return;
    }
    answer(exchange, 200, "{\"sessionKey\":\"" + SESSION_KEY + "\"}");
  }

  private String page(Map<String, String> parameters) {
    int offset = Integer.parseInt(parameters.get("offset"));
    int count = Integer.parseInt(parameters.get("count"));
    String page =
        results.stream().skip(offset).limit(count).collect(Collectors.joining(",", "[", "]"));
    return "{\"preview\":false,\"init_offset\":"
        + offset
        + ",\"messages\":[],\"fields\":[],\"results\":"
        + page
        + "}";
  }

  private static Map<String, String> parameters(HttpExchange exchange) throws IOException {
    Map<String, String> parameters = new LinkedHashMap<>();
    addEncoded(parameters, exchange.getRequestURI().getRawQuery());
    addEncoded(
        parameters, new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
    return parameters;
  }

  private static void addEncoded(Map<String, String> parameters, String encoded) {
    if (encoded == null || encoded.isEmpty()) {
      return;
    }
    Arrays.stream(encoded.split("&"))
        .map(pair -> pair.split("=", 2))
        .forEach(
            pair ->
                parameters.put(
                    URLDecoder.decode(pair[0], StandardCharsets.UTF_8),
                    pair.length > 1 ? URLDecoder.decode(pair[1], StandardCharsets.UTF_8) : ""));
  }

  private static void answer(HttpExchange exchange, int status, String body) throws IOException {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    exchange.sendResponseHeaders(status, bytes.length);
    exchange.getResponseBody().write(bytes);
  }

  private static void sleep(long millis) {
    if (millis <= 0) {
      return;
    }
    try {
      Thread.sleep(millis);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  private static SSLContext selfSignedForAnotherHost() throws Exception {
    char[] password = "changeit".toCharArray();
    KeyStore keyStore = KeyStore.getInstance("PKCS12");
    try (InputStream in =
        SplunkStub.class.getResourceAsStream("/splunkhecsink/mismatched-host.p12")) {
      keyStore.load(in, password);
    }
    KeyManagerFactory keyManagers =
        KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    keyManagers.init(keyStore, password);
    SSLContext context = SSLContext.getInstance("TLSv1.3");
    context.init(keyManagers.getKeyManagers(), null, null);
    return context;
  }

  @Override
  public void close() {
    server.stop(0);
  }
}
