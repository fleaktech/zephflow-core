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
package io.fleak.zephflow.lib.commands.azureblobsink;

import static io.fleak.zephflow.lib.utils.MiscUtils.*;

import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.google.common.annotations.VisibleForTesting;
import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.azure.AzureClientFactory;
import io.fleak.zephflow.lib.commands.sink.BlobFileWriter;
import io.fleak.zephflow.lib.commands.sink.PassThroughMessagePreProcessor;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.commands.sink.SinkExecutionContext;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.dlq.DlqWriterFactory;
import io.fleak.zephflow.lib.serdes.encode.EncodingCompiler;
import org.apache.commons.lang3.StringUtils;

/**
 * Writes records to an Azure Blob container, one file per batch in the configured format. Batches
 * are cut by {@code batchSize} or {@code flushIntervalMillis}, whichever comes first.
 */
public class AzureBlobSinkCommand extends SimpleSinkCommand<RecordFleakData> {

  // The flusher buffers and cuts batches itself; the command hands every record straight through.
  private static final int PASS_THROUGH_BATCH_SIZE = 1_000_000_000;

  private final AzureClientFactory azureClientFactory;

  protected AzureBlobSinkCommand(
      String nodeId,
      JobContext jobContext,
      ConfigParser configParser,
      ConfigValidator configValidator,
      AzureClientFactory azureClientFactory) {
    super(nodeId, jobContext, configParser, configValidator);
    this.azureClientFactory = azureClientFactory;
  }

  @Override
  public String commandName() {
    return COMMAND_NAME_AZURE_BLOB_SINK;
  }

  @Override
  protected ExecutionContext createExecutionContext(
      MetricClientProvider metricClientProvider,
      JobContext jobContext,
      CommandConfig commandConfig,
      String nodeId) {
    SinkCounters counters =
        createSinkCounters(metricClientProvider, jobContext, commandName(), nodeId);

    AzureBlobSinkDto.Config config = (AzureBlobSinkDto.Config) commandConfig;
    BatchAzureBlobFlusher flusher =
        createFlusher(config, jobContext, counters, metricClientProvider);
    try {
      flusher.initialize();
    } catch (RuntimeException | Error failure) {
      closeAfterFailure(flusher, failure);
      throw failure;
    }

    return new SinkExecutionContext<>(
        flusher,
        new PassThroughMessagePreProcessor(),
        counters.inputMessageCounter(),
        counters.errorCounter(),
        counters.sinkOutputCounter(),
        counters.outputSizeCounter(),
        counters.sinkErrorCounter());
  }

  private BatchAzureBlobFlusher createFlusher(
      AzureBlobSinkDto.Config config,
      JobContext jobContext,
      SinkCounters counters,
      MetricClientProvider metricClientProvider) {
    BlobContainerClient containerClient =
        serviceClient(config, jobContext).getBlobContainerClient(config.getContainerName());
    BlobFileWriter<RecordFleakData> fileWriter =
        EncodingCompiler.fileWriter(config.getEncoding(), AzureBlobSinkConfigValidator.CAPABILITY);

    DlqWriter dlqWriter = null;
    if (jobContext.getDlqConfig() != null) {
      String keyPrefix = (String) jobContext.getOtherProperties().get(JobContext.DATA_KEY_PREFIX);
      dlqWriter =
          DlqWriterFactory.createDlqWriter(
              jobContext.getDlqConfig(),
              keyPrefix,
              metricClientProvider,
              basicCommandMetricTags(jobContext.getMetricTags(), commandName(), nodeId));
    }
    return newFlusher(
        new BatchAzureBlobFlusher.Target(
            containerClient,
            blobNamePrefix(config.getBlobNamePrefix()),
            fileWriter,
            config.getBatchSize() != null
                ? config.getBatchSize()
                : AzureBlobSinkDto.DEFAULT_BATCH_SIZE,
            config.getFlushIntervalMillis() != null
                ? config.getFlushIntervalMillis()
                : AzureBlobSinkDto.DEFAULT_FLUSH_INTERVAL_MILLIS),
        dlqWriter,
        jobContext,
        counters);
  }

  @VisibleForTesting
  BatchAzureBlobFlusher newFlusher(
      BatchAzureBlobFlusher.Target target,
      DlqWriter dlqWriter,
      JobContext jobContext,
      SinkCounters counters) {
    return new BatchAzureBlobFlusher(
        target,
        dlqWriter,
        jobContext,
        nodeId,
        counters.sinkOutputCounter(),
        counters.outputSizeCounter(),
        counters.sinkErrorCounter());
  }

  private BlobServiceClient serviceClient(AzureBlobSinkDto.Config config, JobContext jobContext) {
    if (StringUtils.isNotBlank(config.getConnectionString())) {
      return azureClientFactory.createBlobServiceClientFromConnectionString(
          config.getConnectionString());
    }
    UsernamePasswordCredential credential =
        lookupUsernamePasswordCredential(jobContext, config.getCredentialId());
    return azureClientFactory.createBlobServiceClientFromAccountKey(
        credential.getUsername(), credential.getPassword());
  }

  /** Trims slashes; a missing prefix becomes {@link AzureBlobSinkDto#DEFAULT_BLOB_NAME_PREFIX}. */
  static String blobNamePrefix(String configured) {
    if (configured == null) {
      return AzureBlobSinkDto.DEFAULT_BLOB_NAME_PREFIX;
    }
    return StringUtils.strip(configured.trim(), "/");
  }

  @Override
  protected int batchSize() {
    return PASS_THROUGH_BATCH_SIZE;
  }
}
