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

import com.azure.core.credential.TokenCredential;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.messaging.eventhubs.CheckpointStore;
import com.azure.messaging.eventhubs.EventHubClientBuilder;
import com.azure.messaging.eventhubs.EventHubProducerClient;
import com.azure.messaging.eventhubs.EventProcessorClient;
import com.azure.messaging.eventhubs.EventProcessorClientBuilder;
import com.azure.messaging.eventhubs.checkpointstore.blob.BlobCheckpointStore;
import com.azure.messaging.eventhubs.models.ErrorContext;
import com.azure.messaging.eventhubs.models.EventContext;
import com.azure.messaging.eventhubs.models.EventPosition;
import com.azure.storage.blob.BlobContainerAsyncClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobContainerClientBuilder;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.models.ListBlobsOptions;
import java.io.Serializable;
import java.net.HttpURLConnection;
import java.util.Objects;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

/**
 * Central place that wires the Azure Event Hub client builders. Both the source and the sink
 * resolve authentication identically here — a SAS connection string, or Entra ID (Azure AD) via a
 * {@link TokenCredential} — so the two connectors cannot drift apart.
 *
 * <p>Serializable and injectable so commands can substitute a stub in unit tests, mirroring {@code
 * KafkaConsumerClientFactory} / {@code KafkaProducerClientFactory}.
 */
@Slf4j
public class AzureEventHubClientFactory implements Serializable {

  private static final String INVALID_EVENT_HUB_CONNECTION_STRING =
      "connectionString is not a valid Event Hubs connection string";

  /** Builds a producer client (sink) for the given Event Hub connection. */
  public EventHubProducerClient createProducerClient(AzureEventHubConnectionConfig connection) {
    EventHubClientBuilder builder = new EventHubClientBuilder();
    if (connection.usesConnectionString()) {
      requireMatchingEntityPath(connection);
      parsingConnectionString(
          () -> builder.connectionString(connection.connectionString(), connection.eventHubName()),
          INVALID_EVENT_HUB_CONNECTION_STRING);
    } else {
      builder.credential(
          connection.fullyQualifiedNamespace(),
          connection.eventHubName(),
          resolveTokenCredential(connection));
    }
    return builder.buildProducerClient();
  }

  /**
   * Builds a partition-load-balancing processor client (source). The {@code processEvent} callback
   * is invoked per event (one thread per owned partition) and {@code processError} on partition
   * errors. {@code initialPosition} is only used for partitions that have no persisted checkpoint.
   */
  public EventProcessorClient createProcessorClient(
      AzureEventHubConnectionConfig connection,
      String consumerGroup,
      CheckpointStore checkpointStore,
      EventPosition initialPosition,
      Consumer<EventContext> processEvent,
      Consumer<ErrorContext> processError) {
    EventProcessorClientBuilder builder =
        new EventProcessorClientBuilder()
            .consumerGroup(consumerGroup)
            .checkpointStore(checkpointStore)
            .initialPartitionEventPosition(partitionId -> initialPosition)
            .processEvent(processEvent)
            .processError(processError)
            .trackLastEnqueuedEventProperties(true);
    if (connection.usesConnectionString()) {
      requireMatchingEntityPath(connection);
      parsingConnectionString(
          () -> builder.connectionString(connection.connectionString(), connection.eventHubName()),
          INVALID_EVENT_HUB_CONNECTION_STRING);
    } else {
      builder.credential(
          connection.fullyQualifiedNamespace(),
          connection.eventHubName(),
          resolveTokenCredential(connection));
    }
    return builder.buildEventProcessorClient();
  }

  /**
   * The SDK rejects a mismatch as a parse failure, which would otherwise be reported as a malformed
   * connection string, and logs both names. Reads EntityPath as the SDK's parser does: keys trimmed
   * and case-insensitive, values trimmed, the last one wins, and empty means absent.
   */
  private static void requireMatchingEntityPath(AzureEventHubConnectionConfig connection) {
    String entityPath = null;
    for (String keyValuePair : connection.connectionString().split(";")) {
      String[] pair = keyValuePair.split("=", 2);
      if (pair.length == 2 && pair[0].trim().equalsIgnoreCase("EntityPath")) {
        entityPath = pair[1].trim();
      }
    }
    if (StringUtils.isEmpty(entityPath) || entityPath.equals(connection.eventHubName())) {
      return;
    }
    throw new IllegalArgumentException("connectionString's EntityPath does not match eventHubName");
  }

  /** The SDK's parse failures quote the connection string, so they are replaced. */
  private static void parsingConnectionString(Runnable parse, String failureMessage) {
    try {
      parse.run();
    } catch (RuntimeException e) {
      throw new IllegalArgumentException(failureMessage);
    }
  }

  private static final String INVALID_STORAGE_CONNECTION_STRING =
      "checkpointStorageConnectionString is not a valid storage connection string";
  private static final String INVALID_STORAGE_ENDPOINT =
      "checkpointStorageEndpoint is not a valid URL";

  /**
   * Builds the blob-backed {@link CheckpointStore} used by the source to persist partition offsets.
   * The checkpoint store lives in an Azure Storage account (distinct from the Event Hub namespace):
   * it is addressed either by a storage connection string, or by an endpoint authenticated with the
   * Event Hub's Entra ID credential.
   *
   * <p>The container is created when missing, so a run never starts without anywhere to keep its
   * checkpoints: the processor would otherwise retry {@code ContainerNotFound} in the background
   * while the pipeline looks healthy.
   */
  public CheckpointStore createBlobCheckpointStore(
      AzureEventHubConnectionConfig eventHubConnection,
      String storageConnectionString,
      String storageEndpoint,
      String containerName) {
    BlobContainerClientBuilder builder = new BlobContainerClientBuilder();
    if (StringUtils.isNotBlank(storageConnectionString)) {
      // The SDK logs its parse failures, address and key included, before throwing.
      if (!CheckpointStorageAddress.isValidConnectionString(storageConnectionString)) {
        throw new IllegalArgumentException(INVALID_STORAGE_CONNECTION_STRING);
      }
      parsingConnectionString(
          () -> builder.connectionString(storageConnectionString),
          INVALID_STORAGE_CONNECTION_STRING);
    } else {
      if (!CheckpointStorageAddress.isValidEndpoint(storageEndpoint)) {
        throw new IllegalArgumentException(INVALID_STORAGE_ENDPOINT);
      }
      parsingConnectionString(() -> builder.endpoint(storageEndpoint), INVALID_STORAGE_ENDPOINT);
      builder.credential(resolveTokenCredential(eventHubConnection));
    }
    // containerName MUST be set AFTER connectionString()/endpoint(): both re-parse the address and
    // reset the container to the default "$root", so setting it earlier is silently discarded
    // (yields a ContainerNotFound 404 against "$root" at load-balancing time).
    builder.containerName(containerName);
    ensureCheckpointContainer(builder.buildClient());
    BlobContainerAsyncClient containerClient = builder.buildAsyncClient();
    return new BlobCheckpointStore(containerClient);
  }

  /**
   * Creates the checkpoint container if it is missing, or fails with a message the user can act on.
   *
   * <p>A credential scoped to the container (a container SAS, a container-level role) cannot create
   * containers and gets 403 even from Get Container Properties, yet can work inside an existing
   * one. So after a 403 the container is probed by listing one blob; this proves the container
   * exists and is readable, not that checkpoints can be written.
   */
  static void ensureCheckpointContainer(BlobContainerClient container) {
    BlobStorageException createError;
    try {
      if (container.createIfNotExists()) {
        // A new container holds no checkpoints: a renamed one makes the source re-read the hub.
        log.warn(
            "Created checkpoint container '{}' in storage account '{}'; partitions start from"
                + " the configured initial position",
            container.getBlobContainerName(),
            container.getAccountName());
      }
      return;
    } catch (BlobStorageException e) {
      if (e.getStatusCode() != HttpURLConnection.HTTP_FORBIDDEN) {
        throw unreachable(container, e);
      }
      createError = e;
    } catch (RuntimeException e) {
      throw unreachable(container, e);
    }
    // The SDK has already logged the 403 at ERROR; say why startup carries on.
    log.info(
        "Not allowed to create checkpoint container '{}'; checking that it already exists",
        container.getBlobContainerName());
    try {
      container
          .listBlobs(new ListBlobsOptions().setMaxResultsPerPage(1), null)
          .iterator()
          .hasNext();
    } catch (BlobStorageException e) {
      if (e.getStatusCode() == HttpURLConnection.HTTP_NOT_FOUND) {
        IllegalStateException missing =
            new IllegalStateException(
                String.format(
                    "Checkpoint container '%s' not found in storage account '%s', and the"
                        + " checkpoint credential is not allowed to create it. Create the"
                        + " container, or use a credential that may create containers (an account"
                        + " key, a SAS with create permission, or Storage Blob Data Contributor on"
                        + " the storage account).",
                    container.getBlobContainerName(), container.getAccountName()),
                e);
        missing.addSuppressed(createError);
        throw missing;
      }
      throw unreachable(container, e);
    } catch (RuntimeException e) {
      throw unreachable(container, e);
    }
  }

  private static IllegalStateException unreachable(BlobContainerClient container, Exception e) {
    String reason =
        e instanceof BlobStorageException storage
            ? (storage.getStatusCode() + " " + Objects.toString(storage.getErrorCode(), "")).strip()
            : Objects.toString(e.getMessage(), e.getClass().getSimpleName());
    return new IllegalStateException(
        String.format(
            "Cannot use checkpoint container '%s' in storage account '%s': %s",
            container.getBlobContainerName(), container.getAccountName(), reason),
        e);
  }

  private TokenCredential resolveTokenCredential(AzureEventHubConnectionConfig connection) {
    if (connection.usesServicePrincipal()) {
      return new ClientSecretCredentialBuilder()
          .tenantId(connection.tenantId())
          .clientId(connection.clientId())
          .clientSecret(connection.clientSecret())
          .build();
    }
    return new DefaultAzureCredentialBuilder().build();
  }
}
