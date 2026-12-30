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
package io.fleak.zephflow.lib.commands.s3realtimesource;

import static io.fleak.zephflow.lib.utils.MiscUtils.*;

import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.commands.source.*;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.dlq.DlqWriterFactory;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Stream;
import lombok.AccessLevel;
import lombok.Getter;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.services.sqs.SqsClient;

public class S3RealtimeSourceCommand extends SimpleSourceCommand<S3EventMessage> {

  private final AwsClientFactory awsClientFactory;

  @Getter(AccessLevel.PACKAGE)
  private SpoolDirectory spoolDirectory;

  public S3RealtimeSourceCommand(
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
    S3RealtimeSourceDto.Config config = (S3RealtimeSourceDto.Config) commandConfig;

    return credentialsSource(jobContext, config, config.getCredentialId())
        .ownedBy(
            sqsCredentials ->
                s3CredentialsSource(jobContext, config, sqsCredentials)
                    .ownedBy(
                        s3Credentials ->
                            createExecutionContext(
                                metricClientProvider,
                                jobContext,
                                config,
                                nodeId,
                                sqsCredentials,
                                s3Credentials)));
  }

  private AwsCredentialsSource s3CredentialsSource(
      JobContext jobContext,
      S3RealtimeSourceDto.Config config,
      AwsCredentialsSource sqsCredentials) {
    String s3CredentialId = config.getS3CredentialId();
    if (StringUtils.isBlank(s3CredentialId) || s3CredentialId.equals(config.getCredentialId())) {
      return sqsCredentials;
    }
    return credentialsSource(jobContext, config, s3CredentialId);
  }

  private AwsCredentialsSource credentialsSource(
      JobContext jobContext, S3RealtimeSourceDto.Config config, String credentialId) {
    return awsClientFactory.credentialsSource(
        lookupAwsCredentialOpt(jobContext, credentialId, config.getCredentialRequired())
            .orElse(null));
  }

  private ExecutionContext createExecutionContext(
      MetricClientProvider metricClientProvider,
      JobContext jobContext,
      S3RealtimeSourceDto.Config config,
      String nodeId,
      AwsCredentialsSource sqsCredentials,
      AwsCredentialsSource s3Credentials) {
    SqsClient sqsClient = awsClientFactory.sqsClient(config.getRegionStr(), sqsCredentials);
    S3RegionalClientProvider s3Clients =
        new S3RegionalClientProvider(
            region ->
                awsClientFactory.s3Client(region, s3Credentials, config.getS3EndpointOverride()));
    try {
      return createExecutionContext(
          metricClientProvider,
          jobContext,
          config,
          nodeId,
          Stream.of(sqsCredentials, s3Credentials).distinct().toList(),
          sqsClient,
          s3Clients);
    } catch (RuntimeException | Error failure) {
      closeAfterFailure(s3Clients, failure);
      closeAfterFailure(sqsClient, failure);
      throw failure;
    }
  }

  private ExecutionContext createExecutionContext(
      MetricClientProvider metricClientProvider,
      JobContext jobContext,
      S3RealtimeSourceDto.Config config,
      String nodeId,
      List<AwsCredentialsSource> credentials,
      SqsClient sqsClient,
      S3RegionalClientProvider s3Clients) {
    Map<String, String> metricTags =
        basicCommandMetricTags(jobContext.getMetricTags(), commandName(), nodeId);
    FleakCounter dataSizeCounter =
        metricClientProvider.counter(METRIC_NAME_INPUT_EVENT_SIZE_COUNT, metricTags);
    FleakCounter inputEventCounter =
        metricClientProvider.counter(METRIC_NAME_INPUT_EVENT_COUNT, metricTags);
    FleakCounter deserializeFailureCounter =
        metricClientProvider.counter(METRIC_NAME_INPUT_DESER_ERR_COUNT, metricTags);
    FleakCounter skippedObjectCounter =
        metricClientProvider.counter(METRIC_NAME_SKIPPED_OBJECT_COUNT, metricTags);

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

    Queue<String> confirmedReceiptHandles = new ConcurrentLinkedQueue<>();

    S3Decoding decoding = S3Decoding.of(config);
    long heapBytes = S3DecodeLimits.nominalHeapBytes();
    spoolDirectory = SpoolDirectory.create();
    RawDataEncoder<S3EventMessage> encoder = new S3RealtimeRawDataEncoder();
    RawDataConverter<S3EventMessage> converter =
        new S3RealtimeRawDataConverter(
            s3Clients,
            new S3ObjectDecoder(decoding, heapBytes),
            decoding.formatName(),
            orDefault(
                config.getMaxObjectSizeBytes(), S3RealtimeSourceDto.DEFAULT_MAX_OBJECT_SIZE_BYTES),
            spoolDirectory.getPath(),
            S3DecodeLimits.batchBytes(heapBytes),
            confirmedReceiptHandles,
            dlqWriter,
            encoder,
            nodeId,
            skippedObjectCounter);
    Fetcher<S3EventMessage> fetcher =
        new S3RealtimeSourceFetcher(
            sqsClient,
            s3Clients,
            credentials,
            config.getQueueUrl(),
            orDefault(
                config.getMaxNumberOfMessages(),
                S3RealtimeSourceDto.DEFAULT_MAX_NUMBER_OF_MESSAGES),
            orDefault(config.getWaitTimeSeconds(), S3RealtimeSourceDto.DEFAULT_WAIT_TIME_SECONDS),
            orDefault(
                config.getVisibilityTimeoutSeconds(),
                S3RealtimeSourceDto.DEFAULT_VISIBILITY_TIMEOUT_SECONDS),
            orDefault(config.getMaxRetries(), S3RealtimeSourceDto.DEFAULT_MAX_RETRIES),
            dlqWriter,
            nodeId,
            deserializeFailureCounter,
            confirmedReceiptHandles);

    // The converter dead-letters its own failures, downstream ones included; the framework writes
    // only what escapes it. The context owns closing the writer.
    return new SourceExecutionContext<>(
        fetcher,
        converter,
        encoder,
        dataSizeCounter,
        inputEventCounter,
        deserializeFailureCounter,
        dlqWriter);
  }

  private static int orDefault(Integer value, int defaultValue) {
    return value != null ? value : defaultValue;
  }

  private static long orDefault(Long value, long defaultValue) {
    return value != null ? value : defaultValue;
  }

  @Override
  public void terminate() throws IOException {
    try {
      super.terminate();
    } finally {
      if (spoolDirectory != null) {
        spoolDirectory.close();
        spoolDirectory = null;
      }
    }
  }

  @Override
  public SourceType sourceType() {
    return SourceType.STREAMING;
  }

  @Override
  public String commandName() {
    return COMMAND_NAME_S3_REALTIME_SOURCE;
  }
}
