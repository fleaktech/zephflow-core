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
package io.fleak.zephflow.lib.commands.azureeventhub;

import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static org.junit.jupiter.api.Assertions.*;

import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobContainerClientBuilder;
import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.api.ScalarSinkCommand;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.commands.azureeventhubsink.AzureEventHubSinkCommand;
import io.fleak.zephflow.lib.commands.azureeventhubsink.AzureEventHubSinkCommandFactory;
import io.fleak.zephflow.lib.commands.azureeventhubsink.AzureEventHubSinkDto;
import io.fleak.zephflow.lib.commands.azureeventhubsource.AzureEventHubSourceCommand;
import io.fleak.zephflow.lib.commands.azureeventhubsource.AzureEventHubSourceCommandFactory;
import io.fleak.zephflow.lib.commands.azureeventhubsource.AzureEventHubSourceDto;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.serdes.encode.EncodeTestSupport;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.IntPredicate;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.azure.AzuriteContainer;
import org.testcontainers.azure.EventHubsEmulatorContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * End-to-end test against the real Azure Event Hubs emulator (+ Azurite for checkpoint storage):
 * the sink publishes events, the source consumes them back and persists partition checkpoints to
 * Azurite. Requires Docker.
 */
@Slf4j
@Tag("integration")
@Testcontainers
public class AzureEventHubIntegrationTest {

  private static final String EVENT_HUB_NAME = "eh1";
  private static final String CONSUMER_GROUP = "cg1";
  private static final String CHECKPOINT_CONTAINER = "checkpoints";

  private static final String EMULATOR_CONFIG_JSON =
      """
      {
        "UserConfig": {
          "NamespaceConfig": [
            {
              "Type": "EventHub",
              "Name": "emulatorNs1",
              "Entities": [
                {
                  "Name": "eh1",
                  "PartitionCount": "1",
                  "ConsumerGroups": [ { "Name": "cg1" } ]
                }
              ]
            }
          ],
          "LoggingConfig": { "Type": "File" }
        }
      }
      """;

  private static final Network NETWORK = Network.newNetwork();

  private static AzuriteContainer azurite;
  private static EventHubsEmulatorContainer eventHubs;

  @BeforeAll
  static void startContainers() {
    azurite =
        new AzuriteContainer("mcr.microsoft.com/azure-storage/azurite:3.35.0").withNetwork(NETWORK);
    azurite.start();

    eventHubs =
        new EventHubsEmulatorContainer("mcr.microsoft.com/azure-messaging/eventhubs-emulator:2.1.0")
            .acceptLicense()
            .withNetwork(NETWORK)
            .withAzuriteContainer(azurite)
            .withConfig(Transferable.of(EMULATOR_CONFIG_JSON));
    eventHubs.start();

    // Pre-created: the source must leave an existing container as it is.
    containerClient(CHECKPOINT_CONTAINER).createIfNotExists();
  }

  @AfterAll
  static void stopContainers() {
    if (eventHubs != null) {
      eventHubs.stop();
    }
    if (azurite != null) {
      azurite.stop();
    }
    NETWORK.close();
  }

  @Test
  void publishesAndConsumesEventsWithCheckpointing() throws Exception {
    int eventCount = 5;

    publishEvents(0, eventCount);

    // Ids from 100 belong to the missing-container test, which may run first on the same hub.
    CollectingAcceptor acceptor = new CollectingAcceptor(eventCount, id -> id < 100);
    AzureEventHubSourceCommand sourceCommand = buildSourceCommand(CHECKPOINT_CONTAINER);

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      executor.submit(
          () -> {
            sourceCommand.initialize(new MetricClientProvider.NoopMetricClientProvider());
            sourceCommand.execute("test_user", acceptor);
          });

      boolean received = acceptor.latch.await(90, TimeUnit.SECONDS);
      assertTrue(received, "did not receive all events within timeout");

      List<Integer> ids =
          acceptor.received.stream()
              .map(r -> ((Number) r.unwrap().get("id")).intValue())
              .filter(id -> id < 100)
              .sorted()
              .collect(Collectors.toList());
      assertEquals(List.of(0, 1, 2, 3, 4), ids);

      // Checkpoint path exercised end-to-end: a checkpoint blob was written to Azurite.
      assertTrue(
          checkpointBlobWritten(CHECKPOINT_CONTAINER),
          "expected a checkpoint blob to be written to Azurite");
    } finally {
      sourceCommand.terminate();
      executor.shutdownNow();
      //noinspection ResultOfMethodCallIgnored
      executor.awaitTermination(10, TimeUnit.SECONDS);
    }
  }

  @Test
  void createsMissingCheckpointContainerAndConsumes() throws Exception {
    // Never created up front: the source must create it before the processor claims partitions.
    String missingContainer = "missing-checkpoints";
    assertFalse(containerClient(missingContainer).exists());
    publishEvents(100, 3);

    // A fresh container has no checkpoints, so EARLIEST also replays the other test's events.
    CollectingAcceptor acceptor = new CollectingAcceptor(3, id -> id >= 100);
    AzureEventHubSourceCommand sourceCommand = buildSourceCommand(missingContainer);

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      executor.submit(
          () -> {
            sourceCommand.initialize(new MetricClientProvider.NoopMetricClientProvider());
            sourceCommand.execute("test_user", acceptor);
          });

      assertTrue(
          acceptor.latch.await(90, TimeUnit.SECONDS),
          "did not receive the events: the checkpoint container was not created");
      assertTrue(containerClient(missingContainer).exists());
      assertTrue(
          checkpointBlobWritten(missingContainer),
          "expected a checkpoint blob in the created container");
    } finally {
      sourceCommand.terminate();
      executor.shutdownNow();
      //noinspection ResultOfMethodCallIgnored
      executor.awaitTermination(10, TimeUnit.SECONDS);
    }
  }

  @Test
  void failsToStartWhenTheCheckpointContainerCannotBeUsed() {
    // A wrong account key is refused on create and on the probe, as an unusable credential is.
    String wrongKey = Base64.getEncoder().encodeToString(new byte[64]);
    String storage =
        azurite.getConnectionString().replaceFirst("AccountKey=[^;]+", "AccountKey=" + wrongKey);
    AzureEventHubSourceCommand sourceCommand =
        buildSourceCommand("missing-checkpoints-denied", storage);

    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> sourceCommand.initialize(new MetricClientProvider.NoopMetricClientProvider()));
    assertTrue(
        e.getMessage()
            .startsWith(
                "Cannot use checkpoint container 'missing-checkpoints-denied' in storage account"
                    + " 'devstoreaccount1': 403"),
        e.getMessage());
  }

  private void publishEvents(int firstId, int eventCount) throws Exception {
    AzureEventHubSinkDto.Config config =
        AzureEventHubSinkDto.Config.builder()
            .connectionString(eventHubs.getConnectionString())
            .eventHubName(EVENT_HUB_NAME)
            .encoding(EncodeTestSupport.format("{\"type\":\"json\",\"mode\":\"object\"}"))
            .build();

    AzureEventHubSinkCommand sink =
        (AzureEventHubSinkCommand)
            new AzureEventHubSinkCommandFactory().createCommand("sink", TestUtils.JOB_CONTEXT);
    sink.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));
    sink.initialize(new MetricClientProvider.NoopMetricClientProvider());

    List<RecordFleakData> events = new ArrayList<>();
    for (int i = firstId; i < firstId + eventCount; i++) {
      events.add((RecordFleakData) FleakData.wrap(java.util.Map.of("id", i)));
    }

    ScalarSinkCommand.SinkResult result =
        sink.writeToSink(events, "test_user", sink.getExecutionContext());
    assertEquals(eventCount, result.getSuccessCount());
    sink.terminate();
  }

  private AzureEventHubSourceCommand buildSourceCommand(String checkpointContainer) {
    return buildSourceCommand(checkpointContainer, azurite.getConnectionString());
  }

  private AzureEventHubSourceCommand buildSourceCommand(
      String checkpointContainer, String checkpointStorage) {
    AzureEventHubSourceDto.Config config =
        AzureEventHubSourceDto.Config.builder()
            .connectionString(eventHubs.getConnectionString())
            .eventHubName(EVENT_HUB_NAME)
            .consumerGroup(CONSUMER_GROUP)
            .checkpointStorageConnectionString(checkpointStorage)
            .checkpointContainerName(checkpointContainer)
            .decoding(Decodings.uncompressed(Decodings.JSON_OBJECT))
            .initialPosition(AzureEventHubSourceDto.InitialPosition.EARLIEST)
            .commitStrategy(AzureEventHubSourceDto.CommitStrategyType.PER_RECORD)
            .build();

    AzureEventHubSourceCommand command =
        (AzureEventHubSourceCommand)
            new AzureEventHubSourceCommandFactory().createCommand("source", TestUtils.JOB_CONTEXT);
    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));
    return command;
  }

  private static BlobContainerClient containerClient(String containerName) {
    return new BlobContainerClientBuilder()
        .connectionString(azurite.getConnectionString())
        .containerName(containerName)
        .buildClient();
  }

  private boolean checkpointBlobWritten(String containerName) {
    return StreamSupport.stream(containerClient(containerName).listBlobs().spliterator(), false)
        .anyMatch(b -> b.getName().contains("checkpoint"));
  }

  private static class CollectingAcceptor implements SourceEventAcceptor {
    private final List<RecordFleakData> received = Collections.synchronizedList(new ArrayList<>());
    private final CountDownLatch latch;
    private final IntPredicate counted;

    CollectingAcceptor(int expected, IntPredicate counted) {
      this.latch = new CountDownLatch(expected);
      this.counted = counted;
    }

    @Override
    public void accept(List<RecordFleakData> records) {
      received.addAll(records);
      records.stream()
          .filter(r -> counted.test(((Number) r.unwrap().get("id")).intValue()))
          .forEach(r -> latch.countDown());
    }

    @Override
    public void terminate() {}
  }
}
