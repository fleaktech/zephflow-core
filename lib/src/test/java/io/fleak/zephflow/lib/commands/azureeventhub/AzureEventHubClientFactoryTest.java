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
import static java.util.Map.entry;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.*;

import com.azure.core.exception.ClientAuthenticationException;
import com.azure.core.http.rest.PagedIterable;
import com.azure.messaging.eventhubs.CheckpointStore;
import com.azure.messaging.eventhubs.EventHubProducerClient;
import com.azure.messaging.eventhubs.models.EventPosition;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobContainerClientBuilder;
import com.azure.storage.blob.models.BlobErrorCode;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.BlobStorageException;
import io.fleak.zephflow.lib.utils.BoundedLogCapture;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.logging.log4j.core.LogEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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

  @ParameterizedTest
  @ValueSource(
      strings = {
        "DefaultEndpointsProtocol=https;AccountName=account;AccountKey=s3cr3t-sentinel;"
            + "BlobEndpoint=https://user:s3cr3t-sentinel@blob host/",
        "AccountName=account;AccountKey=s3cr3t-sentinel;"
            + "BlobEndpoint=s3cr3t-sentinel.blob.core.windows.net/",
        "DefaultEndpointsProtocol=https;AccountName=account;AccountKey=s3cr3t-sentinel;"
            + "EndpointSuffix=s3cr3t-sentinel core.windows.net",
        "UseDevelopmentStorage=true;DevelopmentStorageProxyUri=http://user:s3cr3t-sentinel@proxy host",
        "UseDevelopmentStorage=true;DevelopmentStorageProxyUri=s3cr3t-sentinel/proxy"
      })
  void malformedStorageConnectionStringStaysOutOfErrorsAndLogs(String storageConnectionString) {
    assertCheckpointStoreRejectsWithoutSentinel(
        storageConnectionString,
        null,
        "checkpointStorageConnectionString is not a valid storage connection string");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3cr3t-sentinel@account.blob.core.windows.net/",
        "https://user:s3cr3t-sentinel@blob host/",
        "https://user:s3cr3t-sentinel@account.blob.core.windows.net:port/"
      })
  void malformedStorageEndpointStaysOutOfErrorsAndLogs(String storageEndpoint) {
    assertCheckpointStoreRejectsWithoutSentinel(
        null, storageEndpoint, "checkpointStorageEndpoint is not a valid URL");
  }

  @Test
  void acceptsExactlyTheStorageConnectionStringsTheSdkAccepts() {
    Map<String, Boolean> expected =
        Map.ofEntries(
            entry(
                "DefaultEndpointsProtocol=https;AccountName=account;AccountKey=a2V5;EndpointSuffix=core.windows.net",
                true),
            entry("DefaultEndpointsProtocol=https;AccountName=account;AccountKey=a2V5", true),
            entry("AccountName=account;AccountKey=a2V5", true),
            entry(" AccountName=account ; AccountKey=a2V5 ;", true),
            entry("AccountName=account;AccountKey=a2V5;QueueEndpoint=https://queue.example/", true),
            entry("DefaultEndpointsProtocol=ftp;AccountName=account;AccountKey=a2V5", true),
            entry(
                "BlobEndpoint=https://account.blob.core.windows.net/;SharedAccessSignature=sv=2022-11-02&ss=b&srt=co&sp=rwlc&sig=c2ln",
                true),
            entry("AccountName=account;SharedAccessSignature=sv=2022-11-02&sig=c2ln", true),
            entry("BlobEndpoint=https://account.blob.core.windows.net/", true),
            entry(
                "BlobEndpoint=https://account.blob.core.windows.net/;BlobSecondaryEndpoint=https://account-secondary.blob.core.windows.net/",
                true),
            entry(
                "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=a2V5;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;",
                true),
            entry("UseDevelopmentStorage=true", true),
            entry("UseDevelopmentStorage=TRUE;DevelopmentStorageProxyUri=http://proxy.local", true),
            entry("UseDevelopmentStorage=true;DevelopmentStorageProxyUri=proxy", false),
            entry("UseDevelopmentStorage=false", false),
            entry("UseDevelopmentStorage=true;AccountName=account", false),
            entry("QueueEndpoint=https://queue.example/", false),
            entry(
                "AccountName=account;AccountKey=a2V5;BlobSecondaryEndpoint=https://blob.example/",
                false),
            entry(
                "AccountName=account;AccountKey=a2V5;SharedAccessSignature=sv=2022-11-02&sig=c2ln",
                false),
            entry("AccountName=account", false),
            entry("AccountKey=a2V5;BlobEndpoint=https://blob.example/", false),
            entry("AccountName=account;AccountKey", false),
            entry("AccountName=account;AccountKey=", false),
            entry("DefaultEndpointsProtocol= ;AccountName=account;AccountKey=a2V5", false),
            entry("AccountName= ;AccountKey=a2V5", false),
            entry("DefaultEndpointsProtocol=gopher;AccountName=account;AccountKey=a2V5", false),
            entry("BlobEndpoint=account.blob.core.windows.net", false),
            entry("BlobEndpoint=https://account.blob.core.windows.net:port/", false),
            entry("BlobEndpoint=https://blob.example/;Unknown=value", false),
            entry(";;", false),
            entry(
                "DefaultEndpointsProtocol=https;AccountName=account;AccountKey=a2V5;BlobEndpoint=https://user:password@blob host/",
                false),
            entry(
                "DefaultEndpointsProtocol=https;AccountName=account;AccountKey=a2V5;EndpointSuffix=bad suffix",
                false));

    assertEquals(
        expected,
        sdkVerdicts(
            expected.keySet(),
            connectionString ->
                new BlobContainerClientBuilder().connectionString(connectionString)));
    assertEquals(
        expected, verdicts(expected.keySet(), CheckpointStorageAddress::isValidConnectionString));
  }

  @Test
  void acceptsExactlyTheStorageEndpointsTheSdkAccepts() {
    Map<String, Boolean> expected =
        Map.ofEntries(
            entry("https://account.blob.core.windows.net", true),
            entry("https://account.blob.core.windows.net/checkpoints?sv=2022-11-02&sig=c2ln", true),
            entry("http://127.0.0.1:10000/devstoreaccount1", true),
            entry("https://user:password@account.blob.core.windows.net/", true),
            entry("ftp://account.blob.core.windows.net/", true),
            entry("account.blob.core.windows.net", false),
            entry("gopher://account.blob.core.windows.net/", false),
            entry("https://blob host/", false),
            entry("https://account.blob.core.windows.net:port/", false));

    assertEquals(
        expected,
        sdkVerdicts(
            expected.keySet(), endpoint -> new BlobContainerClientBuilder().endpoint(endpoint)));
    assertEquals(expected, verdicts(expected.keySet(), CheckpointStorageAddress::isValidEndpoint));
  }

  private static Map<String, Boolean> sdkVerdicts(Set<String> inputs, Consumer<String> sdkParse) {
    Map<String, Boolean> verdicts = new HashMap<>();
    for (String input : inputs) {
      try {
        sdkParse.accept(input);
        verdicts.put(input, true);
      } catch (RuntimeException e) {
        verdicts.put(input, false);
      }
    }
    return verdicts;
  }

  private static Map<String, Boolean> verdicts(Set<String> inputs, Predicate<String> check) {
    return inputs.stream().collect(Collectors.toMap(input -> input, check::test));
  }

  private static void assertCheckpointStoreRejectsWithoutSentinel(
      String storageConnectionString, String storageEndpoint, String expectedMessage) {
    try (BoundedLogCapture logs = BoundedLogCapture.everyLogger()) {
      IllegalArgumentException failure =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  new AzureEventHubClientFactory()
                      .createBlobCheckpointStore(
                          null, storageConnectionString, storageEndpoint, "checkpoints"));

      assertEquals(List.of(expectedMessage), causeChainMessages(failure));
      assertEquals(List.of(), linesContaining(logs.events(), "s3cr3t-sentinel"));
    }
  }

  private static List<String> linesContaining(List<LogEvent> events, String text) {
    return events.stream()
        .flatMap(
            event ->
                Stream.concat(
                    Stream.of(event.getMessage().getFormattedMessage()),
                    event.getThrown() == null
                        ? Stream.empty()
                        : causeChainMessages(event.getThrown()).stream()))
        .filter(line -> line != null && line.contains(text))
        .toList();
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

  @Test
  void theLastEntityPathDecidesAMismatchAsTheSdkDoes() {
    AzureEventHubConnectionConfig connection =
        new AzureEventHubConnectionConfig(
            "Endpoint=sb://namespace.servicebus.windows.net/;SharedAccessKeyName=send;"
                + "SharedAccessKey=key;EntityPath=events;EntityPath=s3cr3t-sentinel-hub",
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
        List.of("connectionString's EntityPath does not match eventHubName"),
        causeChainMessages(failure));
  }

  @Test
  void anEmptyLastEntityPathCountsAsAbsentAsTheSdkDoes() {
    AzureEventHubConnectionConfig connection =
        new AzureEventHubConnectionConfig(
            "Endpoint=sb://namespace.servicebus.windows.net/;SharedAccessKeyName=send;"
                + "SharedAccessKey=key;EntityPath=other-hub; entitypath = ",
            null,
            "events",
            null,
            null,
            null);

    try (EventHubProducerClient client =
        new AzureEventHubClientFactory().createProducerClient(connection)) {
      assertEquals("events", client.getEventHubName());
    }
  }
}
