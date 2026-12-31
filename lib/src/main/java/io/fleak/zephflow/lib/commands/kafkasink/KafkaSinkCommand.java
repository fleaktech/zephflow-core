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
package io.fleak.zephflow.lib.commands.kafkasink;

import static io.fleak.zephflow.lib.utils.MiscUtils.COMMAND_NAME_KAFKA_SINK;
import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_NAME_SINK_WRITE_FAILURE_COUNT;
import static io.fleak.zephflow.lib.utils.MiscUtils.basicCommandMetricTags;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.metric.MetricClientProvider.NoopMetricClientProvider.NoopFleakCounter;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.ChronicleStoreForward;
import io.fleak.zephflow.lib.commands.sink.PassThroughMessagePreProcessor;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.SinkExecutionContext;
import io.fleak.zephflow.lib.commands.sink.SinkStoreForward;
import io.fleak.zephflow.lib.commands.sink.StoreForwardPaths;
import io.fleak.zephflow.lib.kafka.KafkaClientProperties;
import io.fleak.zephflow.lib.pathselect.PathExpression;
import io.fleak.zephflow.lib.serdes.encode.EncodingCompiler;
import io.fleak.zephflow.lib.serdes.encode.RecordEncoder;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.PartitionInfo;

public class KafkaSinkCommand extends SimpleSinkCommand<RecordFleakData> {

  private final KafkaProducerClientFactory kafkaProducerClientFactory;

  protected KafkaSinkCommand(
      String nodeId,
      JobContext jobContext,
      ConfigParser configParser,
      ConfigValidator configValidator,
      KafkaProducerClientFactory kafkaProducerClientFactory) {
    super(nodeId, jobContext, configParser, configValidator);
    this.kafkaProducerClientFactory = kafkaProducerClientFactory;
  }

  @Override
  public String commandName() {
    return COMMAND_NAME_KAFKA_SINK;
  }

  @Override
  protected ExecutionContext createExecutionContext(
      MetricClientProvider metricClientProvider,
      JobContext jobContext,
      CommandConfig commandConfig,
      String nodeId) {
    SinkCounters counters =
        createSinkCounters(metricClientProvider, jobContext, commandName(), nodeId);

    KafkaSinkDto.Config config = (KafkaSinkDto.Config) commandConfig;
    // A test run is an ephemeral, in-memory single shot; durable store-and-forward buffering is
    // meaningless there and would leave an orphaned, still-locked on-disk queue that blocks the
    // next run. Force it off in test mode.
    boolean bounded = jobContext.getExecutionHooks() != null;
    boolean storeAndForwardEnabled =
        config.isStoreAndForwardEnabled() && !isTestMode(jobContext) && !bounded;

    boolean waitForBrokerAcks =
        bounded
            || storeAndForwardEnabled
            || config.getDeliveryMode() != KafkaSinkDto.DeliveryMode.FIRE_AND_FORGET;

    boolean deferredConfirmation =
        waitForBrokerAcks
            && !bounded
            && !storeAndForwardEnabled
            && isDeliveryConfirmationDeferred();

    KafkaConnectionFailureClassifier connectionFailureClassifier =
        waitForBrokerAcks ? new KafkaConnectionFailureClassifier() : null;

    StalledSendReporter stalledSends =
        new StalledSendReporter(
            config.getTopic(),
            metricClientProvider.counter(
                METRIC_NAME_SINK_WRITE_FAILURE_COUNT,
                basicCommandMetricTags(jobContext.getMetricTags(), commandName(), nodeId)),
            System::nanoTime);

    SimpleSinkCommand.Flusher<RecordFleakData> flusher =
        createKafkaFlusher(
            config,
            storeAndForwardEnabled,
            waitForBrokerAcks,
            deferredConfirmation,
            counters.sinkOutputCounter(),
            counters.outputSizeCounter(),
            counters.sinkErrorCounter(),
            connectionFailureClassifier,
            stalledSends);

    SimpleSinkCommand.SinkMessagePreProcessor<RecordFleakData> messagePreProcessor =
        new PassThroughMessagePreProcessor();

    SinkStoreForward storeForward =
        createStoreForward(
            metricClientProvider,
            jobContext,
            config,
            storeAndForwardEnabled,
            nodeId,
            flusher,
            messagePreProcessor,
            connectionFailureClassifier,
            counters);

    return new SinkExecutionContext<>(
        flusher,
        messagePreProcessor,
        storeForward,
        counters.inputMessageCounter(),
        counters.errorCounter(),
        new NoopFleakCounter(),
        new NoopFleakCounter(),
        counters.sinkErrorCounter());
  }

  private SimpleSinkCommand.Flusher<RecordFleakData> createKafkaFlusher(
      KafkaSinkDto.Config config,
      boolean storeAndForwardEnabled,
      boolean waitForBrokerAcks,
      boolean deferredConfirmation,
      FleakCounter asyncDeliveredCountCounter,
      FleakCounter asyncDeliveredSizeCounter,
      FleakCounter asyncErrorCounter,
      KafkaConnectionFailureClassifier connectionFailureClassifier,
      StalledSendReporter stalledSends) {
    Properties props = KafkaClientProperties.sink(config, jobContext);
    boolean isTestMode = isTestMode(jobContext);
    if (deferredConfirmation && !isTestMode) {
      waitOutBrokerOutages(props);
    }

    RecordEncoder recordEncoder = recordEncoder(config);

    PathExpression partitionKeyExpression =
        Optional.ofNullable(config.getPartitionKeyFieldExpressionStr())
            .filter(StringUtils::isNotBlank)
            .map(PathExpression::fromString)
            .orElse(null);

    KafkaProducer<byte[], byte[]> producer = kafkaProducerClientFactory.createKafkaProducer(props);

    if (isTestMode) {
      verifyConnectivity(producer, config);
    }

    if (deferredConfirmation) {
      stalledSends.start();
    }

    return new KafkaSinkFlusher(
        producer,
        config.getTopic(),
        recordEncoder,
        partitionKeyExpression,
        asyncDeliveredCountCounter,
        asyncDeliveredSizeCounter,
        asyncErrorCounter,
        waitForBrokerAcks && !deferredConfirmation,
        deferredConfirmation,
        connectionFailureClassifier,
        storeAndForwardEnabled,
        stalledSends);
  }

  /**
   * The producer keeps its records in order while it retries, which a resend by the sink would not.
   * A node that sets its own delivery timeout keeps Kafka's limits.
   */
  private static void waitOutBrokerOutages(Properties props) {
    if (props.containsKey(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG)) {
      return;
    }
    props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, Integer.toString(Integer.MAX_VALUE));
    props.putIfAbsent(ProducerConfig.MAX_BLOCK_MS_CONFIG, Long.toString(Long.MAX_VALUE));
  }

  private static RecordEncoder recordEncoder(KafkaSinkDto.Config config) {
    return EncodingCompiler.recordEncoder(
        config.getEncoding(), KafkaSinkConfigValidator.CAPABILITY);
  }

  private static final int STORE_FORWARD_DRAIN_CHUNK = 1000;
  private static final String METRIC_NAME_STORE_FORWARD_BUFFERED = "store_forward_buffered_count";
  private static final String METRIC_NAME_STORE_FORWARD_REPLAYED = "store_forward_replayed_count";
  private static final String METRIC_NAME_STORE_FORWARD_DROPPED = "store_forward_dropped_count";

  private SinkStoreForward createStoreForward(
      MetricClientProvider metricClientProvider,
      JobContext jobContext,
      KafkaSinkDto.Config config,
      boolean storeAndForwardEnabled,
      String nodeId,
      SimpleSinkCommand.Flusher<RecordFleakData> flusher,
      SimpleSinkCommand.SinkMessagePreProcessor<RecordFleakData> preprocessor,
      KafkaConnectionFailureClassifier classifier,
      SinkCounters counters) {
    if (!storeAndForwardEnabled) {
      return SinkStoreForward.noop();
    }

    Path storePath = StoreForwardPaths.resolve(config.getLocalStorePath(), jobContext, nodeId);

    Map<String, String> metricTags =
        basicCommandMetricTags(jobContext.getMetricTags(), commandName(), nodeId);

    ChronicleStoreForward storeForward =
        new ChronicleStoreForward(
            new ChronicleStoreForward.Config(
                storePath,
                config.getLocalStoreMaxBytes(),
                config.getForwardRetryIntervalMillis(),
                STORE_FORWARD_DRAIN_CHUNK,
                nodeId),
            classifier.orDestinationFailure(),
            metricClientProvider.counter(METRIC_NAME_STORE_FORWARD_BUFFERED, metricTags),
            metricClientProvider.counter(METRIC_NAME_STORE_FORWARD_REPLAYED, metricTags),
            metricClientProvider.counter(METRIC_NAME_STORE_FORWARD_DROPPED, metricTags));

    // The flusher counts delivered records itself, so the replay counts only the failures.
    FleakCounter countedByTheFlusher = new NoopFleakCounter();
    storeForward.start(
        storedRecordReplay(
            flusher,
            preprocessor,
            new SinkCounters(
                counters.inputMessageCounter(),
                counters.errorCounter(),
                countedByTheFlusher,
                countedByTheFlusher,
                counters.sinkErrorCounter())));
    return storeForward;
  }

  private static boolean isTestMode(JobContext jobContext) {
    return jobContext != null
        && Boolean.TRUE.equals(jobContext.getOtherProperties().get(JobContext.FLAG_TEST_MODE));
  }

  /**
   * Fails the test run immediately if the broker is unreachable or misconfigured, instead of
   * blocking {@code max.block.ms} for every event and then silently reporting success (FLE-840).
   * One bounded metadata lookup (capped by {@code max.block.ms}, set to 10s in test mode) surfaces
   * the real connection/auth failure.
   */
  private static void verifyConnectivity(
      KafkaProducer<byte[], byte[]> producer, KafkaSinkDto.Config config) {
    try {
      List<PartitionInfo> partitions = producer.partitionsFor(config.getTopic());
      if (partitions == null || partitions.isEmpty()) {
        throw new IllegalStateException(
            "topic '%s' not found or has no partitions".formatted(config.getTopic()));
      }
    } catch (Exception e) {
      producer.close(Duration.ZERO);
      throw new IllegalArgumentException(
          "Failed to reach Kafka broker for topic '%s'. Check the broker address, credentials, and security/SASL settings."
              .formatted(config.getTopic()),
          e);
    }
  }

  @Override
  protected int batchSize() {
    // Use very large batch size to effectively disable SimpleSinkCommand-level batching
    // Let Kafka's native batching handle throughput optimization
    return Integer.MAX_VALUE;
  }
}
