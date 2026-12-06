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

import static io.fleak.zephflow.lib.TestUtils.causeChainMessages;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.*;

import com.azure.core.exception.ClientAuthenticationException;
import com.azure.core.http.rest.PagedIterable;
import com.azure.messaging.eventhubs.CheckpointStore;
import com.azure.messaging.eventhubs.models.EventPosition;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.models.BlobErrorCode;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.BlobStorageException;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AzureEventHubClientFactoryTest {

  private BlobContainerClient container;

  @BeforeEach
  void setUp() {
    container = mock(BlobContainerClient.class);
    when(container.getBlobContainerName()).thenReturn("eventhub-checkpoints");
    when(container.getAccountName()).thenReturn("fleakqa");
  }

  @Test
  void createsTheContainerWhenAllowed() {
    when(container.createIfNotExists()).thenReturn(true);

    AzureEventHubClientFactory.ensureCheckpointContainer(container);

    verify(container).createIfNotExists();
    verify(container, never()).listBlobs(any(), any());
  }

  @Test
  void leavesAnExistingContainerAlone() {
    when(container.createIfNotExists()).thenReturn(false);

    AzureEventHubClientFactory.ensureCheckpointContainer(container);

    verify(container).createIfNotExists();
    verify(container, never()).listBlobs(any(), any());
  }

  @Test
  void namesTheStatusWhenAzureSendsNoErrorCode() {
    BlobStorageException createError = storageError(403, "AuthorizationFailure");
    when(container.createIfNotExists()).thenThrow(createError);
    BlobStorageException listError = mock(BlobStorageException.class);
    when(listError.getStatusCode()).thenReturn(403);
    mockListing(listError);

    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> AzureEventHubClientFactory.ensureCheckpointContainer(container));
    assertEquals(
        "Cannot use checkpoint container 'eventhub-checkpoints' in storage account 'fleakqa': 403",
        e.getMessage());
  }

  @Test
  void namesTheExceptionTypeWhenItHasNoMessage() {
    when(container.createIfNotExists()).thenThrow(new IllegalArgumentException());

    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> AzureEventHubClientFactory.ensureCheckpointContainer(container));
    assertEquals(
        "Cannot use checkpoint container 'eventhub-checkpoints' in storage account 'fleakqa':"
            + " IllegalArgumentException",
        e.getMessage());
  }

  @Test
  void acceptsAnExistingContainerTheCredentialCannotCreate() {
    // A container SAS gets 403 on create but can list blobs, which is all checkpointing needs.
    BlobStorageException createError = storageError(403, "AuthorizationFailure");
    when(container.createIfNotExists()).thenThrow(createError);
    Iterator<BlobItem> listing = mockListing(null);

    assertDoesNotThrow(() -> AzureEventHubClientFactory.ensureCheckpointContainer(container));
    // hasNext() is what sends the List Blobs request.
    verify(listing).hasNext();
  }

  @Test
  void failsWhenTheContainerIsMissingAndCannotBeCreated() {
    BlobStorageException createError = storageError(403, "AuthorizationFailure");
    when(container.createIfNotExists()).thenThrow(createError);
    BlobStorageException listError = storageError(404, "ContainerNotFound");
    mockListing(listError);

    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> AzureEventHubClientFactory.ensureCheckpointContainer(container));
    assertEquals(
        "Checkpoint container 'eventhub-checkpoints' not found in storage account 'fleakqa', and"
            + " the checkpoint credential is not allowed to create it. Create the container, or use"
            + " a credential that may create containers (an account key, a SAS with create"
            + " permission, or Storage Blob Data Contributor on the storage account).",
        e.getMessage());
    assertSame(listError, e.getCause());
    assertArrayEquals(new Throwable[] {createError}, e.getSuppressed());
  }

  @Test
  void failsWhenTheContainerCannotBeAccessedAtAll() {
    BlobStorageException createError = storageError(403, "AuthorizationFailure");
    when(container.createIfNotExists()).thenThrow(createError);
    BlobStorageException listError = storageError(403, "AuthorizationPermissionMismatch");
    mockListing(listError);

    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> AzureEventHubClientFactory.ensureCheckpointContainer(container));
    assertEquals(
        "Cannot use checkpoint container 'eventhub-checkpoints' in storage account 'fleakqa':"
            + " 403 AuthorizationPermissionMismatch",
        e.getMessage());
    assertSame(listError, e.getCause());
  }

  @Test
  void failsWhenTheProbeCannotReachStorage() {
    BlobStorageException createError = storageError(403, "AuthorizationFailure");
    when(container.createIfNotExists()).thenThrow(createError);
    RuntimeException listError = new RuntimeException("Connection reset");
    PagedIterable<BlobItem> page = pageWith(failingIterator(listError));
    when(container.listBlobs(any(), isNull())).thenReturn(page);

    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> AzureEventHubClientFactory.ensureCheckpointContainer(container));
    assertEquals(
        "Cannot use checkpoint container 'eventhub-checkpoints' in storage account 'fleakqa':"
            + " Connection reset",
        e.getMessage());
    assertSame(listError, e.getCause());
  }

  @Test
  void failsFastOnOtherStorageErrors() {
    BlobStorageException createError = storageError(500, "InternalError");
    when(container.createIfNotExists()).thenThrow(createError);

    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> AzureEventHubClientFactory.ensureCheckpointContainer(container));
    assertEquals(
        "Cannot use checkpoint container 'eventhub-checkpoints' in storage account 'fleakqa':"
            + " 500 InternalError",
        e.getMessage());
    assertSame(createError, e.getCause());
    verify(container, never()).listBlobs(any(), any());
  }

  @Test
  void failsFastWhenTheCredentialIsRejected() {
    when(container.createIfNotExists())
        .thenThrow(new ClientAuthenticationException("AADSTS7000215: Invalid client secret", null));

    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> AzureEventHubClientFactory.ensureCheckpointContainer(container));
    assertEquals(
        "Cannot use checkpoint container 'eventhub-checkpoints' in storage account 'fleakqa':"
            + " AADSTS7000215: Invalid client secret",
        e.getMessage());
  }

  private static BlobStorageException storageError(int status, String code) {
    BlobStorageException e = mock(BlobStorageException.class);
    when(e.getStatusCode()).thenReturn(status);
    when(e.getErrorCode()).thenReturn(BlobErrorCode.fromString(code));
    return e;
  }

  /** Like the SDK, the listing is lazy: the request, and its failure, happen in hasNext(). */
  private Iterator<BlobItem> mockListing(BlobStorageException failure) {
    Iterator<BlobItem> listing = failure == null ? emptyIterator() : failingIterator(failure);
    PagedIterable<BlobItem> page = pageWith(listing);
    when(container.listBlobs(any(), isNull())).thenReturn(page);
    return listing;
  }

  @SuppressWarnings("unchecked")
  private static Iterator<BlobItem> emptyIterator() {
    Iterator<BlobItem> listing = mock(Iterator.class);
    when(listing.hasNext()).thenReturn(false);
    return listing;
  }

  @SuppressWarnings("unchecked")
  private static Iterator<BlobItem> failingIterator(RuntimeException failure) {
    Iterator<BlobItem> listing = mock(Iterator.class);
    when(listing.hasNext()).thenThrow(failure);
    return listing;
  }

  @SuppressWarnings("unchecked")
  private static PagedIterable<BlobItem> pageWith(Iterator<BlobItem> listing) {
    PagedIterable<BlobItem> page = mock(PagedIterable.class);
    when(page.iterator()).thenReturn(listing);
    return page;
  }

  @Test
  void malformedConnectionStringStaysOutOfTheMessage() {
    AzureEventHubConnectionConfig connection =
        new AzureEventHubConnectionConfig(
            "Endpoint=sb://user:s3cr3t-sentinel@namespace host/;SharedAccessKeyName=send;"
                + "SharedAccessKey=s3cr3t-sentinel",
            null,
            "events",
            null,
            null,
            null);

    IllegalArgumentException failure =
        assertThrows(
            IllegalArgumentException.class,
            () -> new AzureEventHubClientFactory().createProducerClient(connection));

    assertEquals(
        List.of("connectionString is not a valid Event Hubs connection string"),
        causeChainMessages(failure));
  }

  @Test
  void malformedStorageConnectionStringStaysOutOfTheMessage() {
    IllegalArgumentException failure =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new AzureEventHubClientFactory()
                    .createBlobCheckpointStore(
                        null,
                        "DefaultEndpointsProtocol=https;AccountName=account;"
                            + "AccountKey=s3cr3t-sentinel;BlobEndpoint=https://user:s3cr3t-sentinel@blob host/",
                        null,
                        "checkpoints"));

    assertEquals(
        List.of("checkpointStorageConnectionString is not a valid storage connection string"),
        causeChainMessages(failure));
  }

  @Test
  void entityPathMismatchIsReportedWithoutEitherName() {
    AzureEventHubConnectionConfig connection =
        new AzureEventHubConnectionConfig(
            "Endpoint=sb://namespace.servicebus.windows.net/;SharedAccessKeyName=send;"
                + "SharedAccessKey=key;EntityPath=s3cr3t-sentinel-hub",
            null,
            "s3cr3t-sentinel-events",
            null,
            null,
            null);
    AzureEventHubClientFactory factory = new AzureEventHubClientFactory();
    String expectedMessage = "connectionString's EntityPath does not match eventHubName";

    assertEquals(
        List.of(List.of(expectedMessage), List.of(expectedMessage)),
        List.of(
            causeChainMessages(
                assertThrows(
                    IllegalArgumentException.class,
                    () -> factory.createProducerClient(connection))),
            causeChainMessages(
                assertThrows(
                    IllegalArgumentException.class,
                    () ->
                        factory.createProcessorClient(
                            connection,
                            "$Default",
                            mock(CheckpointStore.class),
                            EventPosition.earliest(),
                            event -> {},
                            error -> {})))));
  }
}
