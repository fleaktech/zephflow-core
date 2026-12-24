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

import static io.fleak.zephflow.lib.utils.MiscUtils.*;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.commands.sink.ChronicleStoreForward;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.SinkExecutionContext;
import io.fleak.zephflow.lib.commands.sink.SinkStoreForward;
import io.fleak.zephflow.lib.credentials.ApiKeyCredential;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.dlq.DlqWriterFactory;
import io.fleak.zephflow.lib.utils.TrustAllManager;
import java.io.Closeable;
import java.io.IOException;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.SocketAddress;
import java.net.URI;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import lombok.RequiredArgsConstructor;
import okhttp3.Dispatcher;
import okhttp3.OkHttpClient;

public class SplunkHecSinkCommand extends SimpleSinkCommand<SplunkHecOutboundEvent> {

  private static final ThreadFactory DISPATCHER_THREADS =
      Thread.ofPlatform().name("splunk-hec-http-", 0).daemon().factory();

  protected SplunkHecSinkCommand(
      String nodeId,
      JobContext jobContext,
      ConfigParser configParser,
      ConfigValidator configValidator) {
    super(nodeId, jobContext, configParser, configValidator);
  }

  @Override
  public String commandName() {
    return COMMAND_NAME_SPLUNK_HEC_SINK;
  }

  @Override
  protected ExecutionContext createExecutionContext(
      MetricClientProvider metricClientProvider,
      JobContext jobContext,
      CommandConfig commandConfig,
      String nodeId) {
    SinkCounters counters =
        createSinkCounters(metricClientProvider, jobContext, commandName(), nodeId);

    SplunkHecSinkDto.Config config = (SplunkHecSinkDto.Config) commandConfig;

    ApiKeyCredential credential = lookupApiKeyCredential(jobContext, config.getCredentialId());
    String hecToken = credential.getKey();

    boolean verifySsl = config.getVerifySsl() == null || config.getVerifySsl();
    OkHttpClient httpClient = buildHttpClient(verifySsl);

    int batchSize =
        config.getBatchSize() != null ? config.getBatchSize() : SplunkHecSinkDto.DEFAULT_BATCH_SIZE;
    long flushIntervalMillis =
        config.getFlushIntervalMillis() != null
            ? config.getFlushIntervalMillis()
            : SplunkHecSinkDto.DEFAULT_FLUSH_INTERVAL_MILLIS;
    DlqWriter dlqWriter =
        createDlqWriter(
            jobContext,
            metricClientProvider,
            basicCommandMetricTags(jobContext.getMetricTags(), commandName(), nodeId));
    // the flusher, once built, owns the DLQ writer and closes it
    Closeable opened = dlqWriter;
    try {
      SplunkHecSinkFlusher flusher =
          new SplunkHecSinkFlusher(
              config.getHecUrl(),
              hecToken,
              httpClient,
              batchSize,
              flushIntervalMillis,
              dlqWriter,
              jobContext,
              nodeId,
              counters.sinkOutputCounter(),
              counters.outputSizeCounter(),
              counters.sinkErrorCounter());
      opened = flusher;
      var messagePreProcessor = SplunkHecSinkMessageProcessor.fromConfig(config);
      messagePreProcessor.observeWith(runObserver, nodeId);

      HecDestinationFailureClassifier classifier = new HecDestinationFailureClassifier();
      SinkStoreForward storeForward =
          storeAndForwardEnabled(config.isStoreAndForwardEnabled(), jobContext)
              ? newStoreForward(
                  metricClientProvider,
                  jobContext,
                  config.getLocalStorePath(),
                  config.getLocalStoreMaxBytes(),
                  config.getForwardRetryIntervalMillis(),
                  batchSize,
                  ChronicleStoreForward.Config.UNLIMITED_RETRIES,
                  flusher::keepsForReplay)
              : SinkStoreForward.noop();
      closeStoreOnFailure(
          storeForward,
          () -> {
            flusher.enableStoreForward(storeForward, classifier);
            flusher.initialize();
            storeForward.start(
                flusher.replayTarget(
                    // The observer saw these records before they were buffered.
                    SplunkHecSinkMessageProcessor.fromConfig(config),
                    counters.sinkOutputCounter(),
                    counters.outputSizeCounter(),
                    counters.sinkErrorCounter(),
                    counters.errorCounter()));
          });

      return new SinkExecutionContext<>(
          flusher,
          messagePreProcessor,
          storeForward,
          counters.inputMessageCounter(),
          counters.errorCounter(),
          counters.sinkOutputCounter(),
          counters.outputSizeCounter(),
          counters.sinkErrorCounter());
    } catch (RuntimeException | Error failure) {
      closeAfterFailure(opened, failure);
      throw failure;
    }
  }

  private static DlqWriter createDlqWriter(
      JobContext jobContext,
      MetricClientProvider metricClientProvider,
      Map<String, String> metricTags) {
    JobContext.DlqConfig dlqConfig = jobContext.getDlqConfig();
    if (dlqConfig == null) {
      return null;
    }
    String keyPrefix = (String) jobContext.getOtherProperties().get(JobContext.DATA_KEY_PREFIX);
    DlqWriter writer =
        DlqWriterFactory.createDlqWriter(dlqConfig, keyPrefix, metricClientProvider, metricTags);
    writer.open();
    return writer;
  }

  @Override
  protected int batchSize() {
    return Integer.MAX_VALUE;
  }

  /**
   * Builds the HTTP client. It tries every address of the HEC host until one accepts the
   * connection. When verifySsl is false, the client trusts all certificates and skips hostname
   * verification — intended for self-signed Splunk deployments. The unsafe path is deliberately
   * confined to this method so it is easy to grep for.
   */
  static OkHttpClient buildHttpClient(boolean verifySsl) {
    OkHttpClient.Builder builder =
        new OkHttpClient.Builder()
            .dispatcher(new Dispatcher(Executors.newCachedThreadPool(DISPATCHER_THREADS)))
            .connectTimeout(Duration.ofSeconds(30))
            .readTimeout(Duration.ZERO)
            .writeTimeout(Duration.ZERO)
            .callTimeout(Duration.ofSeconds(60))
            .followRedirects(false)
            .followSslRedirects(false);
    ProxySelector jvmProxySelector = ProxySelector.getDefault();
    if (jvmProxySelector != null) {
      builder.proxySelector(new FirstProxyOnly(jvmProxySelector));
    }
    if (verifySsl) {
      return withJvmDefaultTls(builder).build();
    }
    try {
      TrustAllManager trustAll = new TrustAllManager();
      SSLContext sslContext = SSLContext.getInstance("TLSv1.3");
      sslContext.init(null, new TrustManager[] {trustAll}, new SecureRandom());
      return builder
          .sslSocketFactory(sslContext.getSocketFactory(), trustAll)
          .hostnameVerifier((hostname, session) -> true)
          .build();
    } catch (Exception e) {
      throw new RuntimeException("Failed to build trust-all HttpClient", e);
    }
  }

  /** The JVM's default SSL context, so a default client key store still sends its certificate. */
  private static OkHttpClient.Builder withJvmDefaultTls(OkHttpClient.Builder builder) {
    try {
      TrustManagerFactory trustManagers =
          TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
      trustManagers.init((KeyStore) null);
      X509TrustManager trustManager =
          Arrays.stream(trustManagers.getTrustManagers())
              .filter(X509TrustManager.class::isInstance)
              .map(X509TrustManager.class::cast)
              .findFirst()
              .orElseThrow();
      return builder.sslSocketFactory(SSLContext.getDefault().getSocketFactory(), trustManager);
    } catch (GeneralSecurityException e) {
      throw new RuntimeException("Failed to load the JVM default TLS settings", e);
    }
  }

  /**
   * Hands OkHttp only the first proxy the JVM selects. OkHttp would otherwise fall back to the next
   * entry, often a direct connection, when that proxy refuses.
   */
  @RequiredArgsConstructor
  private static final class FirstProxyOnly extends ProxySelector {
    private final ProxySelector jvmProxySelector;

    @Override
    public List<Proxy> select(URI uri) {
      List<Proxy> proxies = jvmProxySelector.select(uri);
      return proxies.isEmpty() ? List.of(Proxy.NO_PROXY) : List.of(proxies.getFirst());
    }

    @Override
    public void connectFailed(URI uri, SocketAddress address, IOException failure) {
      jvmProxySelector.connectFailed(uri, address, failure);
    }
  }
}
