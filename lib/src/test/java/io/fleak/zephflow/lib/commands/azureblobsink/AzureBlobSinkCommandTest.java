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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.azure.AzureClientFactory;
import io.fleak.zephflow.lib.commands.JsonConfigParser;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Which Azure client the sink builds for each way of authenticating. */
class AzureBlobSinkCommandTest {

  private static final Map<String, Object> JSON_LINES =
      Map.of("format", Map.of("type", "json", "mode", "lines"));

  @Test
  void accountKeyCredentialBuildsASharedKeyClient() throws Exception {
    AzureClientFactory factory = factory();
    run(factory, Map.of("containerName", "logs", "credentialId", "cred1", "encoding", JSON_LINES));

    verify(factory).createBlobServiceClientFromAccountKey("principal", "secret");
    verify(factory, never())
        .createBlobServiceClientFromClientSecret(
            anyString(), anyString(), anyString(), anyString());
  }

  @Test
  void tenantIdBuildsAnEntraIdClientOnTheNamedAccount() throws Exception {
    AzureClientFactory factory = factory();
    run(
        factory,
        Map.of(
            "containerName",
            "logs",
            "credentialId",
            "cred1",
            "tenantId",
            "tenant-1",
            "accountName",
            "fleakstorage",
            "encoding",
            JSON_LINES));

    verify(factory)
        .createBlobServiceClientFromClientSecret("fleakstorage", "tenant-1", "principal", "secret");
    verify(factory, never()).createBlobServiceClientFromAccountKey(anyString(), anyString());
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
    when(factory.createBlobServiceClientFromClientSecret(
            anyString(), anyString(), anyString(), anyString()))
        .thenReturn(service);
    return factory;
  }

  private static void run(AzureClientFactory factory, Map<String, Object> config) throws Exception {
    JobContext jobContext =
        JobContext.builder()
            .metricTags(JOB_CONTEXT.getMetricTags())
            .otherProperties(
                new HashMap<>(
                    Map.of("cred1", new UsernamePasswordCredential("principal", "secret"))))
            .build();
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
