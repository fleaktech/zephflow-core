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
package io.fleak.zephflow.lib.commands.kinesissource;

import static io.fleak.zephflow.lib.utils.MiscUtils.*;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.commands.filedecode.SourceDecoding;
import io.fleak.zephflow.lib.commands.source.*;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.dlq.DlqWriterFactory;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import io.fleak.zephflow.lib.serdes.decode.config.DecodingConfig;
import java.util.Map;
import java.util.Optional;

public class KinesisSourceCommand extends SimpleSourceCommand<SerializedEvent> {
  private final AwsClientFactory awsClientFactory;

  public KinesisSourceCommand(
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
    KinesisSourceDto.Config config = (KinesisSourceDto.Config) commandConfig;

    Fetcher<SerializedEvent> fetcher = createKinesisFetcher(config, jobContext);
    try {
      return createExecutionContext(metricClientProvider, jobContext, config, nodeId, fetcher);
    } catch (RuntimeException | Error failure) {
      closeAfterFailure(fetcher, failure);
      throw failure;
    }
  }

  private ExecutionContext createExecutionContext(
      MetricClientProvider metricClientProvider,
      JobContext jobContext,
      KinesisSourceDto.Config config,
      String nodeId,
      Fetcher<SerializedEvent> fetcher) {
    RawDataEncoder<SerializedEvent> encoder = new BytesRawDataEncoder();
    RawDataConverter<SerializedEvent> converter = createRawDataConverter(config);

    Map<String, String> metricTags =
        basicCommandMetricTags(jobContext.getMetricTags(), commandName(), nodeId);
    FleakCounter dataSizeCounter =
        metricClientProvider.counter(METRIC_NAME_INPUT_EVENT_SIZE_COUNT, metricTags);
    FleakCounter inputEventCounter =
        metricClientProvider.counter(METRIC_NAME_INPUT_EVENT_COUNT, metricTags);
    FleakCounter deserializeFailureCounter =
        metricClientProvider.counter(METRIC_NAME_INPUT_DESER_ERR_COUNT, metricTags);

    String keyPrefix = (String) jobContext.getOtherProperties().get(JobContext.DATA_KEY_PREFIX);
    DlqWriter dlqWriter =
        Optional.of(jobContext)
            .map(JobContext::getDlqConfig)
            .map(
                c ->
                    DlqWriterFactory.createDlqWriter(
                        c, keyPrefix, metricClientProvider, metricTags))
            .orElse(null);
    if (dlqWriter != null) {
      dlqWriter.open();
    }

    return new SourceExecutionContext<>(
        fetcher,
        converter,
        encoder,
        dataSizeCounter,
        inputEventCounter,
        deserializeFailureCounter,
        dlqWriter);
  }

  private Fetcher<SerializedEvent> createKinesisFetcher(
      KinesisSourceDto.Config config, JobContext jobContext) {
    KinesisSourceFetcher fetcher =
        awsClientFactory
            .credentialsSource(
                lookupAwsCredentialOpt(
                        jobContext, config.getCredentialId(), config.getCredentialRequired())
                    .orElse(null))
            .ownedBy(credentials -> newFetcher(config, credentials));
    try {
      fetcher.start();
    } catch (RuntimeException | Error failure) {
      closeAfterFailure(fetcher, failure);
      throw failure;
    }
    return fetcher;
  }

  KinesisSourceFetcher newFetcher(
      KinesisSourceDto.Config config, AwsCredentialsSource credentials) {
    return new KinesisSourceFetcher(config, credentials);
  }

  static RawDataConverter<SerializedEvent> createRawDataConverter(KinesisSourceDto.Config config) {
    return new MessageDecodingConverter(
        decodingConfig(config), MessageDecodingConverter.Unit.MESSAGE);
  }

  static DecodingConfig decodingConfig(KinesisSourceDto.Config config) {
    return new SourceDecoding(config.getDecoding()).decodingConfig();
  }

  @Override
  public SourceType sourceType() {
    return SourceType.STREAMING;
  }

  @Override
  public String commandName() {
    return COMMAND_NAME_KINESIS_SOURCE;
  }
}
