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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

/**
 * The part of the Splunk management API the Splunk source uses, over HTTPS on 127.0.0.1 with a
 * self-signed certificate that names {@code splunk-hec.invalid}, not the host the source dials.
 * Every answer that is not a success carries {@link #BODY_MARKER}.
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
  private volatile int loginStatus = 200;
  private volatile int cancelStatus = 200;

  /**
   * @param results the results of the job, each a JSON object
   * @param pollsBeforeDone how many status checks answer that the job is still running
   */
  SplunkStub(List<String> results, int pollsBeforeDone) throws Exception {
    this.results = results;
    this.pollsBeforeDone = pollsBeforeDone;
    server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.setHttpsConfigurator(new HttpsConfigurator(serverContext()));
    server.createContext("/", this::handle);
    server.start();
  }

  /**
   * The URL the source is given: {@code https://localhost:<port>}, which the certificate does not
   * name.
   */
  String url() {
    return "https://localhost:" + server.getAddress().getPort();
  }

  List<Request> requests() {
    return List.copyOf(requests);
  }

  /** Answers the login with this status, and a redirect elsewhere for a 3xx status. */
  void answerLoginWith(int status) {
    loginStatus = status;
  }

  void answerCancelWith(int status) {
    cancelStatus = status;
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
      String jobPath = "/services/search/jobs/" + SID;
      if (path.equals("/services/search/jobs")) {
        answer(exchange, 201, "{\"sid\":\"" + SID + "\"}");
      } else if (path.equals(jobPath)) {
        boolean done = polls.incrementAndGet() > pollsBeforeDone;
        answer(
            exchange,
            200,
            "{\"entry\":[{\"content\":{\"isDone\":"
                + done
                + ",\"resultCount\":"
                + (done ? results.size() : 0)
                + "}}]}");
      } else if (path.equals(jobPath + "/results")) {
        answer(exchange, 200, page(parameters));
      } else if (path.equals(jobPath + "/control")) {
        answer(exchange, cancelStatus, cancelStatus == 200 ? "{}" : BODY_MARKER);
      } else {
        answer(exchange, 404, BODY_MARKER);
      }
    }
  }

  private void login(HttpExchange exchange, Map<String, String> parameters) throws IOException {
    if (loginStatus / 100 == 3) {
      exchange
          .getResponseHeaders()
          .add("Location", "https://elsewhere.invalid/services/auth/login");
      answer(exchange, loginStatus, BODY_MARKER);
      return;
    }
    boolean known =
        USERNAME.equals(parameters.get("username")) && PASSWORD.equals(parameters.get("password"));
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

  private static SSLContext serverContext() throws Exception {
    char[] password = "changeit".toCharArray();
    KeyStore keyStore = KeyStore.getInstance("PKCS12");
    try (InputStream in =
        SplunkStub.class.getResourceAsStream("/splunkhecsink/mismatched-host.p12")) {
      keyStore.load(in, password);
    }
    KeyManagerFactory keyManagers =
        KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    keyManagers.init(keyStore, password);
    SSLContext context = SSLContext.getInstance("TLS");
    context.init(keyManagers.getKeyManagers(), null, null);
    return context;
  }

  @Override
  public void close() {
    server.stop(0);
  }
}
