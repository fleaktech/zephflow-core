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

import static io.fleak.zephflow.lib.TestUtils.JOB_CONTEXT;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.azure.AzureClientFactory;
import io.fleak.zephflow.lib.commands.JsonConfigParser;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.dlq.DlqWriterFactory;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

/** Which Azure client the sink builds, and how it names blobs. */
class AzureBlobSinkCommandTest {

  private static final Map<String, Object> JSON_LINES =
      Map.of("format", Map.of("type", "json", "mode", "lines"));

  @Test
  void accountKeyCredentialBuildsASharedKeyClient() throws Exception {
    AzureClientFactory factory = factory();
    run(factory, Map.of("containerName", "logs", "credentialId", "cred1", "encoding", JSON_LINES));

    verify(factory).createBlobServiceClientFromAccountKey("principal", "secret");
  }

  @Test
  void theJobsDlqConfigReachesTheSink() {
    JobContext jobContext =
        JobContext.builder()
            .metricTags(JOB_CONTEXT.getMetricTags())
            .dlqConfig(new JobContext.DlqConfig() {})
            .otherProperties(
                new HashMap<>(
                    Map.of("cred1", new UsernamePasswordCredential("principal", "secret"))))
            .build();

    assertThrows(
        UnsupportedOperationException.class,
        () ->
            run(
                factory(),
                jobContext,
                Map.of("containerName", "logs", "credentialId", "cred1", "encoding", JSON_LINES)));
  }

  @Test
  void flusherInitializeFailure_closesTheFlusherWhichOwnsTheDlqWriter() throws Exception {
    DlqWriter dlqWriter = mock(DlqWriter.class);
    IllegalStateException initFailure = new IllegalStateException("no temp directory");
    JobContext jobContext =
        JobContext.builder()
            .metricTags(JOB_CONTEXT.getMetricTags())
            .dlqConfig(JobContext.S3DlqConfig.builder().build())
            .otherProperties(
                new HashMap<>(
                    Map.of("cred1", new UsernamePasswordCredential("principal", "secret"))))
            .build();
    try (MockedStatic<DlqWriterFactory> dlqFactory = mockStatic(DlqWriterFactory.class);
        MockedConstruction<BatchAzureBlobFlusher> flushers =
            mockConstruction(
                BatchAzureBlobFlusher.class,
                (flusher, context) -> doThrow(initFailure).when(flusher).initialize())) {
      dlqFactory
          .when(() -> DlqWriterFactory.createDlqWriter(any(), any(), any(), any()))
          .thenReturn(dlqWriter);

      RuntimeException thrown =
          assertThrows(
              RuntimeException.class,
              () ->
                  run(
                      factory(),
                      jobContext,
                      Map.of(
                          "containerName",
                          "logs",
                          "credentialId",
                          "cred1",
                          "encoding",
                          JSON_LINES)));

      assertSame(initFailure, thrown);
      verify(flushers.constructed().getFirst()).close();
      verify(dlqWriter, never()).close();
    }
  }

  @Test
  void blobNamePrefixDropsSlashesAndDefaultsWhenMissing() {
    assertEquals("audit/firewall", AzureBlobSinkCommand.blobNamePrefix("/audit/firewall/"));
    assertEquals("", AzureBlobSinkCommand.blobNamePrefix(""));
    assertEquals(
        AzureBlobSinkDto.DEFAULT_BLOB_NAME_PREFIX, AzureBlobSinkCommand.blobNamePrefix(null));
  }

  private static AzureClientFactory factory() {
    AzureClientFactory factory = mock();
    BlobServiceClient service = mock();
    when(service.getBlobContainerClient(anyString())).thenReturn(mock(BlobContainerClient.class));
    when(factory.createBlobServiceClientFromAccountKey(anyString(), anyString()))
        .thenReturn(service);
    return factory;
  }

  private static void run(AzureClientFactory factory, Map<String, Object> config) throws Exception {
    run(
        factory,
        JobContext.builder()
            .metricTags(JOB_CONTEXT.getMetricTags())
            .otherProperties(
                new HashMap<>(
                    Map.of("cred1", new UsernamePasswordCredential("principal", "secret"))))
            .build(),
        config);
  }

  private static void run(
      AzureClientFactory factory, JobContext jobContext, Map<String, Object> config)
      throws Exception {
    AzureBlobSinkCommand command =
        new AzureBlobSinkCommand(
            "node",
            jobContext,
            new JsonConfigParser<>(AzureBlobSinkDto.Config.class),
            new AzureBlobSinkConfigValidator(),
            factory);
    command.parseAndValidateArg(config);
    try {
      command.initialize(new MetricClientProvider.NoopMetricClientProvider());
    } finally {
      command.terminate();
    }
  }
}
