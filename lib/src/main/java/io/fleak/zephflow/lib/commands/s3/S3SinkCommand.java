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
package io.fleak.zephflow.lib.commands.s3;

import static io.fleak.zephflow.lib.utils.MiscUtils.*;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.commands.sink.BlobFileWriter;
import io.fleak.zephflow.lib.commands.sink.ChronicleStoreForward;
import io.fleak.zephflow.lib.commands.sink.PassThroughMessagePreProcessor;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.SinkExecutionContext;
import io.fleak.zephflow.lib.commands.sink.SinkStoreForward;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.dlq.DlqWriterFactory;
import io.fleak.zephflow.lib.serdes.encode.EncodingCompiler;
import org.apache.commons.lang3.StringUtils;

public class S3SinkCommand extends SimpleSinkCommand<RecordFleakData> {
  private static final int S3_SINK_BATCH_SIZE = 1_000_000_000;

  private final AwsClientFactory awsClientFactory;

  public S3SinkCommand(
      String nodeId,
      JobContext jobContext,
      ConfigParser configParser,
      ConfigValidator configValidator,
      AwsClientFactory awsClientFactory) {
    super(nodeId, jobContext, configParser, configValidator);
    this.awsClientFactory = awsClientFactory;
  }

  @Override
  protected ExecutionContext createExecutionContext(
      MetricClientProvider metricClientProvider,
      JobContext jobContext,
      CommandConfig commandConfig,
      String nodeId) {
    SinkCounters counters =
        createSinkCounters(metricClientProvider, jobContext, commandName(), nodeId);

    S3SinkDto.Config config = (S3SinkDto.Config) commandConfig;
    BatchS3Flusher flusher = createS3Flusher(config, jobContext, counters, metricClientProvider);
    try {
      SimpleSinkCommand.SinkMessagePreProcessor<RecordFleakData> messagePreProcessor =
          new PassThroughMessagePreProcessor();
      S3DestinationFailureClassifier classifier = new S3DestinationFailureClassifier();
      SinkStoreForward storeForward =
          storeAndForwardEnabled(config.isStoreAndForwardEnabled(), jobContext)
              ? newStoreForward(
                  metricClientProvider,
                  jobContext,
                  config.getLocalStorePath(),
                  config.getLocalStoreMaxBytes(),
                  config.getForwardRetryIntervalMillis(),
                  config.getBatchSize(),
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
                    messagePreProcessor,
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
      closeAfterFailure(flusher, failure);
      throw failure;
    }
  }

  private BatchS3Flusher createS3Flusher(
      S3SinkDto.Config config,
      JobContext jobContext,
      SinkCounters counters,
      MetricClientProvider metricClientProvider) {
    AwsClientFactory.S3TransferResources s3TransferResources =
        awsClientFactory
            .credentialsSource(
                lookupAwsCredentialOpt(
                        jobContext, config.getCredentialId(), config.getCredentialRequired())
                    .orElse(null))
            .ownedBy(
                credentials ->
                    awsClientFactory.s3TransferResources(
                        config.getRegionStr(), credentials, config.getS3EndpointOverride()));
    try {
      return createS3Flusher(
          config, jobContext, counters, metricClientProvider, s3TransferResources);
    } catch (RuntimeException | Error failure) {
      closeAfterFailure(s3TransferResources, failure);
      throw failure;
    }
  }

  private BatchS3Flusher createS3Flusher(
      S3SinkDto.Config config,
      JobContext jobContext,
      SinkCounters counters,
      MetricClientProvider metricClientProvider,
      AwsClientFactory.S3TransferResources s3TransferResources) {
    BlobFileWriter<RecordFleakData> fileWriter =
        EncodingCompiler.fileWriter(config.getEncoding(), S3SinkConfigValidator.CAPABILITY);
    String keyPrefix = (String) jobContext.getOtherProperties().get(JobContext.DATA_KEY_PREFIX);
    DlqWriter dlqWriter = null;
    if (jobContext.getDlqConfig() != null) {
      dlqWriter =
          DlqWriterFactory.createDlqWriter(
              jobContext.getDlqConfig(),
              keyPrefix,
              metricClientProvider,
              basicCommandMetricTags(jobContext.getMetricTags(), commandName(), nodeId));
    }
    BatchS3Flusher flusher =
        new BatchS3Flusher(
            s3TransferResources,
            config.getBucketName(),
            StringUtils.stripEnd(config.getKeyName(), "/"),
            fileWriter,
            config.getBatchSize(),
            config.getFlushIntervalMillis(),
            dlqWriter,
            jobContext,
            nodeId,
            counters.sinkOutputCounter(),
            counters.outputSizeCounter(),
            counters.sinkErrorCounter());
    return flusher;
  }

  @Override
  public String commandName() {
    return COMMAND_NAME_S3_SINK;
  }

  @Override
  protected int batchSize() {
    return S3_SINK_BATCH_SIZE;
  }
}
