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
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.models.BlobItem;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.ScalarSinkCommand;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.azure.AzureClientFactory;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/** Writes through the real sink into Azurite and reads the blobs back. */
@Tag("integration")
@Testcontainers
class AzureBlobSinkIntegrationTest {

  private static final int AZURITE_BLOB_PORT = 10000;
  private static final String AZURITE_ACCOUNT = "devstoreaccount1";
  // Valid 64-byte base64 key used only for testing (set on the Azurite container via env var)
  private static final String AZURITE_KEY =
      "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==";
  private static final String CONTAINER = "sink-test";

  @Container
  static GenericContainer<?> AZURITE =
      new GenericContainer<>(
              DockerImageName.parse("mcr.microsoft.com/azure-storage/azurite:3.35.0"))
          .withExposedPorts(AZURITE_BLOB_PORT)
          .withCommand("azurite-blob", "--blobHost", "0.0.0.0")
          .withEnv("AZURITE_ACCOUNTS", AZURITE_ACCOUNT + ":" + AZURITE_KEY);

  private static String connectionString() {
    return "DefaultEndpointsProtocol=http;AccountName="
        + AZURITE_ACCOUNT
        + ";AccountKey="
        + AZURITE_KEY
        + ";BlobEndpoint=http://"
        + AZURITE.getHost()
        + ":"
        + AZURITE.getMappedPort(AZURITE_BLOB_PORT)
        + "/"
        + AZURITE_ACCOUNT
        + ";";
  }

  private static BlobContainerClient container() {
    BlobServiceClient service =
        new AzureClientFactory().createBlobServiceClientFromConnectionString(connectionString());
    return service.getBlobContainerClient(CONTAINER);
  }

  @BeforeEach
  void setup() {
    container().createIfNotExists();
  }

  @AfterEach
  void teardown() {
    container().deleteIfExists();
  }

  @Test
  void jsonLinesBatchLandsAsOneDatePartitionedBlob() throws Exception {
    ScalarSinkCommand.SinkResult result =
        write(
            Map.of(
                "containerName",
                CONTAINER,
                "connectionString",
                connectionString(),
                "blobNamePrefix",
                "/audit/firewall/",
                "encoding",
                Map.of("format", Map.of("type", "json", "mode", "lines"))),
            List.of(Map.of("id", 1, "action", "allow"), Map.of("id", 2, "action", "deny")));

    assertEquals(2, result.getInputCount());
    List<BlobItem> blobs = container().listBlobs().stream().toList();
    assertEquals(1, blobs.size());
    String name = blobs.getFirst().getName();
    assertTrue(
        Pattern.matches(
            "audit/firewall/year=\\d{4}/month=\\d{2}/day=\\d{2}/[0-9a-f-]{36}\\.[a-z]+", name),
        name);
    String body = new String(container().getBlobClient(name).downloadContent().toBytes(), UTF_8);
    List<String> lines = body.lines().toList();
    assertEquals(2, lines.size(), body);
    assertTrue(lines.get(0).contains("\"allow\""), body);
    assertTrue(lines.get(1).contains("\"deny\""), body);
  }

  @Test
  void csvWithAnEmptyPrefixWritesAtTheContainerRoot() throws Exception {
    write(
        Map.of(
            "containerName",
            CONTAINER,
            "connectionString",
            connectionString(),
            "blobNamePrefix",
            "",
            "encoding",
            Map.of("format", Map.of("type", "csv"))),
        List.of(Map.of("id", "1"), Map.of("id", "2"), Map.of("id", "3")));

    List<String> names = container().listBlobs().stream().map(BlobItem::getName).toList();
    assertEquals(1, names.size(), names.toString());
    String name = names.getFirst();
    assertTrue(name.startsWith("year=") && name.endsWith(".csv"), name);
    String body = new String(container().getBlobClient(name).downloadContent().toBytes(), UTF_8);
    assertEquals(List.of("id", "1", "2", "3"), body.lines().toList(), body);
  }

  private static ScalarSinkCommand.SinkResult write(
      Map<String, Object> config, List<Map<String, Object>> rows) throws Exception {
    JobContext jobContext = JobContext.builder().metricTags(JOB_CONTEXT.getMetricTags()).build();
    AzureBlobSinkCommand command =
        (AzureBlobSinkCommand) new AzureBlobSinkCommandFactory().createCommand("node", jobContext);
    command.parseAndValidateArg(config);
    List<RecordFleakData> events =
        rows.stream().map(row -> (RecordFleakData) FleakData.wrap(row)).toList();
    try {
      command.initialize(new MetricClientProvider.NoopMetricClientProvider());
      return command.writeToSink(events, "test_user", command.getExecutionContext());
    } finally {
      // Closing flushes what the batch size has not yet cut.
      command.terminate();
    }
  }
}
