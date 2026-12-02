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
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.type.TypeReference;
import com.splunk.HttpService;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.aws.TestCertificateAuthority;
import io.fleak.zephflow.lib.commands.OperatorCommandRegistry;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import io.fleak.zephflow.lib.utils.MiscUtils;
import java.io.IOException;
import java.lang.reflect.Field;
import java.security.KeyStore;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Two Splunk sources in one JVM against a stub with a self-signed certificate for another host: the
 * certificate setting of one never reaches the other or any JVM-wide TLS default.
 */
class SplunkSourceTlsTest {

  private static final List<Map<String, Object>> EXPECTED_RECORDS =
      List.of(Map.of("host", "web-1", "__host__", "web-1", "_raw", "line one"));

  private SplunkStub stub;

  @BeforeEach
  void startStub() throws Exception {
    stub = new SplunkStub(List.of("{\"host\":\"web-1\",\"_raw\":\"line one\"}"), 0);
  }

  @AfterEach
  void stopStub() {
    stub.close();
  }

  @Test
  void checksOffSourceReadsTheStubAndLeavesEveryJvmWideTlsSettingUnchanged() {
    JvmTlsState before = JvmTlsState.current();

    assertAll(
        () -> assertEquals(EXPECTED_RECORDS, read(source(false))),
        () -> assertEquals(before, JvmTlsState.current()));
  }

  @Test
  void checksOnSourceRefusesTheCertificateAfterAChecksOffSourceRan() {
    JvmTlsState before = JvmTlsState.current();

    assertAll(
        () -> assertEquals(EXPECTED_RECORDS, read(source(false))),
        () -> assertHandshakeRefused(source(true)),
        () -> assertEquals(EXPECTED_RECORDS, read(source(false))),
        () -> assertHandshakeRefused(source(true)),
        () -> assertEquals(before, JvmTlsState.current()));
  }

  @Test
  void checksOnSourceRefusesTheCertificateWhileAChecksOffSourceRuns() throws Exception {
    JvmTlsState before = JvmTlsState.current();
    List<Callable<Object>> sources = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      sources.add(() -> read(source(false)));
      sources.add(
          () -> {
            assertHandshakeRefused(source(true));
            return EXPECTED_RECORDS;
          });
    }
    List<Object> outcomes = new ArrayList<>();
    try (ExecutorService executor = Executors.newFixedThreadPool(sources.size())) {
      for (Future<Object> outcome : executor.invokeAll(sources)) {
        outcomes.add(outcome.get());
      }
    }

    assertAll(
        () -> assertEquals(Collections.nCopies(8, EXPECTED_RECORDS), outcomes),
        () -> assertEquals(before, JvmTlsState.current()));
  }

  @Test
  void aFailureAfterTheLoginLeavesNoClientThreadRunning() throws Exception {
    Set<Thread> before = Thread.getAllStackTraces().keySet();
    SplunkSourceCommand command = source(false);

    assertThrows(
        RuntimeException.class,
        () ->
            command.initialize(
                new MetricClientProvider.NoopMetricClientProvider() {
                  @Override
                  public FleakCounter counter(String name, Map<String, String> tags) {
                    throw new IllegalStateException("metrics unavailable");
                  }
                }));

    List<String> lingering = new ArrayList<>();
    for (Thread thread : Thread.getAllStackTraces().keySet()) {
      if (!before.contains(thread) && thread.getName().startsWith("HttpClient")) {
        thread.join(5_000);
        if (thread.isAlive()) {
          lingering.add(thread.getName());
        }
      }
    }
    assertEquals(List.of(), lingering);
  }

  /**
   * With checks on, a certificate of a trusted authority is accepted only for the host it names:
   * trust and host name are checked apart.
   */
  @Test
  void checksOnRefuseATrustedCertificateForAnotherHost() throws Exception {
    TestCertificateAuthority authority = TestCertificateAuthority.create("splunk-test");
    KeyStore trusted = KeyStore.getInstance("PKCS12");
    trusted.load(null, null);
    trusted.setCertificateEntry("authority", authority.certificate());
    TrustManagerFactory trust =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    trust.init(trusted);
    SSLContext client = SSLContext.getInstance("TLSv1.3");
    client.init(null, trust.getTrustManagers(), null);
    UsernamePasswordCredential credential =
        new UsernamePasswordCredential(SplunkStub.USERNAME, SplunkStub.PASSWORD);
    List<Object> outcomes = new ArrayList<>();
    for (String named : List.of("splunk.invalid", "localhost")) {
      try (SplunkStub stub =
          new SplunkStub(List.of(), 0, authority.serverContextForDnsName(named))) {
        try {
          SplunkSearchClient.connect(
                  stub.url(),
                  credential,
                  client.getSocketFactory(),
                  (host, session) -> false,
                  Duration.ofSeconds(10))
              .close();
          outcomes.add("connected");
        } catch (IOException refused) {
          outcomes.add(refused.getMessage());
        }
      }
    }

    assertEquals(List.of("HTTPS hostname wrong:  should be <localhost>", "connected"), outcomes);
  }

  private void assertHandshakeRefused(SplunkSourceCommand command) {
    RuntimeException failure =
        assertThrows(
            RuntimeException.class,
            () -> command.initialize(new MetricClientProvider.NoopMetricClientProvider()));
    assertTrue(
        ExceptionUtils.getThrowableList(failure).stream()
            .anyMatch(SSLHandshakeException.class::isInstance));
  }

  private SplunkSourceCommand source(boolean validateCertificates) {
    UsernamePasswordCredential credential =
        new UsernamePasswordCredential(SplunkStub.USERNAME, SplunkStub.PASSWORD);
    JobContext jobContext =
        TestUtils.buildJobContext(
            new HashMap<>(
                Map.of(
                    "splunk-cred",
                    OBJECT_MAPPER.convertValue(credential, new TypeReference<>() {}))));
    SplunkSourceCommand command =
        (SplunkSourceCommand)
            OperatorCommandRegistry.OPERATOR_COMMANDS
                .get(MiscUtils.COMMAND_NAME_SPLUNK_SOURCE)
                .createCommand("splunk-node", jobContext);
    SplunkSourceDto.Config config =
        SplunkSourceDto.Config.builder()
            .splunkUrl(stub.url())
            .searchQuery("search index=main")
            .credentialId("splunk-cred")
            .validateCertificates(validateCertificates)
            .build();
    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));
    return command;
  }

  static List<Map<String, Object>> read(SplunkSourceCommand command) {
    command.initialize(new MetricClientProvider.NoopMetricClientProvider());
    List<Map<String, Object>> records = new ArrayList<>();
    command.execute(
        "user",
        new SourceEventAcceptor() {
          @Override
          public void accept(List<RecordFleakData> events) {
            events.stream().map(RecordFleakData::unwrap).forEach(records::add);
          }

          @Override
          public void terminate() {}
        });
    return records;
  }

  /** Every TLS setting a Splunk source could change for others. */
  private record JvmTlsState(
      SSLSocketFactory splunkSocketFactory,
      boolean splunkValidatesCertificates,
      SSLSocketFactory defaultSocketFactory,
      HostnameVerifier defaultHostnameVerifier,
      SSLContext defaultContext) {

    static JvmTlsState current() {
      try {
        Field validate = HttpService.class.getDeclaredField("validateCertificates");
        validate.setAccessible(true);
        return new JvmTlsState(
            HttpService.getSSLSocketFactory(),
            validate.getBoolean(null),
            HttpsURLConnection.getDefaultSSLSocketFactory(),
            HttpsURLConnection.getDefaultHostnameVerifier(),
            SSLContext.getDefault());
      } catch (ReflectiveOperationException | NoSuchAlgorithmException e) {
        throw new IllegalStateException(e);
      }
    }
  }
}
