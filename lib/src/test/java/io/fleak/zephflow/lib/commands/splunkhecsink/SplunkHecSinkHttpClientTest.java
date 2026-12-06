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
package io.fleak.zephflow.lib.commands.splunkhecsink;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import io.fleak.zephflow.lib.utils.TestHostsResolverProvider;
import io.fleak.zephflow.lib.utils.TrustAllManager;
import java.io.IOException;
import java.io.InputStream;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.URI;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.List;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The test server's certificate is self-signed and names splunk-hec.invalid, not localhost. */
class SplunkHecSinkHttpClientTest {

  private HttpsServer server;

  @BeforeEach
  void startServer() throws Exception {
    server = startServer(false);
  }

  @AfterEach
  void stopServer() {
    server.stop(0);
  }

  private static HttpsServer startServer(boolean needClientAuth) throws Exception {
    SSLContext sslContext = testKeyStoreSslContext();
    HttpsServer started = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    started.setHttpsConfigurator(
        new HttpsConfigurator(sslContext) {
          @Override
          public void configure(HttpsParameters parameters) {
            SSLParameters sslParameters = sslContext.getDefaultSSLParameters();
            sslParameters.setNeedClientAuth(needClientAuth);
            parameters.setSSLParameters(sslParameters);
          }
        });
    started.createContext(
        "/",
        exchange -> {
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });
    started.start();
    return started;
  }

  /** Keys and trust both come from the test key store, so its certificate trusts itself. */
  private static SSLContext testKeyStoreSslContext() throws Exception {
    char[] password = "changeit".toCharArray();
    KeyStore keyStore = testKeyStore();
    KeyManagerFactory keyManagers =
        KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    keyManagers.init(keyStore, password);
    TrustManagerFactory trustManagers =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    trustManagers.init(keyStore);
    SSLContext sslContext = SSLContext.getInstance("TLS");
    sslContext.init(keyManagers.getKeyManagers(), trustManagers.getTrustManagers(), null);
    return sslContext;
  }

  private static KeyStore testKeyStore() throws Exception {
    KeyStore keyStore = KeyStore.getInstance("PKCS12");
    try (InputStream in =
        SplunkHecSinkHttpClientTest.class.getResourceAsStream(
            "/splunkhecsink/mismatched-host.p12")) {
      keyStore.load(in, "changeit".toCharArray());
    }
    return keyStore;
  }

  private int get(OkHttpClient client) throws Exception {
    return get(client, "localhost");
  }

  private int get(OkHttpClient client, String host) throws Exception {
    Request request =
        new Request.Builder()
            .url("https://" + host + ":" + server.getAddress().getPort() + "/")
            .build();
    try (Response response = client.newCall(request).execute()) {
      return response.code();
    }
  }

  @Test
  void verifySslOff_acceptsACertificateForAnotherHost() throws Exception {
    assertEquals(200, get(SplunkHecSinkCommand.buildHttpClient(false)));
  }

  @Test
  void trustAllManager_acceptsAnyChainFromEveryEntryPoint() throws Exception {
    KeyStore keyStore = testKeyStore();
    X509Certificate[] chain = {(X509Certificate) keyStore.getCertificate("hec")};
    TrustAllManager manager = new TrustAllManager();
    SSLEngine engine = SSLContext.getDefault().createSSLEngine();

    assertAll(
        () -> manager.checkServerTrusted(chain, "RSA"),
        () -> manager.checkClientTrusted(chain, "RSA"),
        () -> manager.checkServerTrusted(chain, "RSA", engine),
        () -> manager.checkClientTrusted(chain, "RSA", engine),
        () -> manager.checkServerTrusted(chain, "RSA", (Socket) null),
        () -> manager.checkClientTrusted(chain, "RSA", (Socket) null),
        () -> assertArrayEquals(new X509Certificate[0], manager.getAcceptedIssuers()));
  }

  @Test
  void verifySslOn_rejectsAnUntrustedCertificate() {
    assertThrows(
        SSLHandshakeException.class, () -> get(SplunkHecSinkCommand.buildHttpClient(true)));
  }

  @Test
  void verifySslOn_usesTheJvmDefaultSslContextAndItsClientCertificate() throws Exception {
    server.stop(0);
    server = startServer(true);
    SSLContext jvmDefault = SSLContext.getDefault();
    OkHttpClient client;
    SSLContext.setDefault(testKeyStoreSslContext());
    try {
      client = SplunkHecSinkCommand.buildHttpClient(true);
    } finally {
      SSLContext.setDefault(jvmDefault);
    }

    assertEquals(200, get(client, TestHostsResolverProvider.CERTIFICATE_HOST));
  }

  @Test
  void onlyTheFirstProxyOfTheDefaultSelectorIsTried() throws Exception {
    int refusingPort;
    try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
      refusingPort = socket.getLocalPort();
    }
    Proxy refusingProxy =
        new Proxy(Proxy.Type.HTTP, new InetSocketAddress("127.0.0.1", refusingPort));
    ProxySelector jvmDefault = ProxySelector.getDefault();
    OkHttpClient client;
    ProxySelector.setDefault(
        new ProxySelector() {
          @Override
          public List<Proxy> select(URI uri) {
            return List.of(refusingProxy, Proxy.NO_PROXY);
          }

          @Override
          public void connectFailed(URI uri, SocketAddress address, IOException failure) {}
        });
    try {
      client = SplunkHecSinkCommand.buildHttpClient(false);
    } finally {
      ProxySelector.setDefault(jvmDefault);
    }

    assertThrows(ConnectException.class, () -> get(client));
  }
}
