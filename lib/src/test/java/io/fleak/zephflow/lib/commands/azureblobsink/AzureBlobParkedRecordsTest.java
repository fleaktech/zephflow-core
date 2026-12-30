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

import static io.fleak.zephflow.lib.commands.sink.ParkedRecords.*;
import static io.fleak.zephflow.lib.utils.MiscUtils.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpResponse;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.models.BlobStorageException;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.azure.AzureClientFactory;
import io.fleak.zephflow.lib.commands.JsonConfigParser;
import io.fleak.zephflow.lib.commands.sink.ChronicleStoreForward;
import io.fleak.zephflow.lib.commands.sink.ParkedRecords;
import io.fleak.zephflow.lib.commands.sink.SinkExecutionContext;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.parquet.ParquetTestReader;
import io.fleak.zephflow.lib.utils.BoundedLogCapture;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.parquet.example.data.Group;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Records on disk are replayed by the real sink, store and classifier to a fake container. */
@Timeout(60)
class AzureBlobParkedRecordsTest {
  private static final Map<String, Object> TEXT_LINES =
      Map.of("format", Map.of("type", "text", "framing", Map.of("type", "line")));

  /** Uploads of the four attempts a chunk used to get. */
  private static final int GIVEN_UP_AFTER = 12;

  @TempDir Path directory;
  private final List<String> uploaded = new CopyOnWriteArrayList<>();
  private final AtomicInteger failedUploads = new AtomicInteger();
  private volatile RuntimeException failure;
  private ParkedRecords parked;
  private AzureBlobSinkCommand sink;

  @BeforeEach
  void setUp() {
    parked =
        new ParkedRecords(
            directory, Map.of("credential", new UsernamePasswordCredential("account", "key")));
  }

  @AfterEach
  void stop() throws Exception {
    failure = null;
    if (sink != null) sink.terminate();
  }

  @ParameterizedTest
  @CsvSource({"0,", "403, AuthorizationFailure"})
  void recordsStayParkedAndTheReasonIsShownWhileTheContainerCannotBeWritten(int status, String code)
      throws Exception {
    failure =
        status == 0
            ? new UncheckedIOException(new IOException("Connection refused"))
            : refusal(status, code);
    parked.park(List.of(raw("a"), raw("b")));
    try (BoundedLogCapture logs = new BoundedLogCapture(ChronicleStoreForward.class)) {
      start(TEXT_LINES);
      await(() -> failedUploads.get() > GIVEN_UP_AFTER || !storeOf(sink).isBuffering());

      assertEquals(2, storeOf(sink).pendingRecords());
      assertTrue(parked.count(METRIC_NAME_SINK_WRITE_FAILURE_COUNT) >= GIVEN_UP_AFTER);
      String reason = status == 0 ? "" : " (" + code + ", HTTP " + status + ")";
      assertFalse(
          logs.linesContaining("keeping 2 records and retrying: Azure Blob upload failed" + reason)
              .isEmpty());
      assertEquals(List.of(), logs.linesContaining("account.blob"));
    }
    failure = null;
    awaitDrained(sink);

    assertDelivered(List.of("a\nb\n"), 2, 0);
  }

  @Test
  void aRestartDuringTheOutageLosesNothing() throws Exception {
    failure = refusal(503, "ServerBusy");
    parked.park(List.of(raw("a"), raw("b")));
    start(TEXT_LINES);
    await(() -> failedUploads.get() > 0);
    sink.terminate();

    failure = null;
    start(TEXT_LINES);
    awaitDrained(sink);

    assertDelivered(List.of("a\nb\n"), 2, 0);
  }

  @Test
  void recordsStayParkedWhileTheDiskRefusesTheTemporaryFile() throws Exception {
    start(TEXT_LINES);
    Path temporary = flusher().tempDirectory();
    refuseWrites(temporary, true);
    try {
      storeOf(sink).offer(List.of(raw("a"), raw("b")));
      await(
          () ->
              parked.count(METRIC_NAME_SINK_WRITE_FAILURE_COUNT) > GIVEN_UP_AFTER
                  || !storeOf(sink).isBuffering());
      assertEquals(2, storeOf(sink).pendingRecords());
    } finally {
      refuseWrites(temporary, false);
    }
    awaitDrained(sink);

    assertDelivered(List.of("a\nb\n"), 2, 0);
  }

  @Test
  void aRecordThatCannotBeEncodedIsGivenUpAndTheOthersAreDeliveredAfterTheOutage()
      throws Exception {
    failure = refusal(503, "ServerBusy");
    RecordFleakData bad = (RecordFleakData) FleakData.wrap(Map.of("message", "no raw"));
    parked.park(List.of(raw("a"), bad, raw("b")));
    start(TEXT_LINES);
    await(() -> failedUploads.get() > 3);
    assertEquals(0, parked.count(METRIC_NAME_SINK_ERROR_COUNT));
    failure = null;
    awaitDrained(sink);

    assertDelivered(List.of("a\nb\n"), 2, 1);
  }

  /** The check of a single record accepts a decimal that only writing the file refuses. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRecordOnlyTheFileWriterRefusesDoesNotTakeItsNeighboursWithIt(boolean withInvalidRecord)
      throws Exception {
    Map<String, Object> decimal =
        Map.of("type", "bytes", "logicalType", "decimal", "precision", 9, "scale", 2);
    Map<String, Object> schema =
        Map.of(
            "type",
            "record",
            "name",
            "Event",
            "fields",
            List.of(Map.of("name", "id", "type", "int"), Map.of("name", "value", "type", decimal)));
    List<RecordFleakData> records =
        new ArrayList<>(List.of(priced(1, "1.00"), priced(2, "1e2147483647"), priced(3, "3.00")));
    if (withInvalidRecord) records.add(priced("not a number", "4.00"));
    parked.park(records);
    start(Map.of("format", Map.of("type", "parquet", "schema", schema)));
    awaitDrained(sink);

    assertDelivered(List.of("1,3"), 2, withInvalidRecord ? 2 : 1);
  }

  @Test
  void aFullStoreRefusesNewRecordsAndStillDeliversTheParkedOnes() throws Exception {
    failure = refusal(503, "ServerBusy");
    start(TEXT_LINES);
    try (ChronicleStoreForward store = parked.smallStoreFor(sink, 60)) {
      int stored = store.offer(List.of(raw("a"), raw("b"), raw("c"), raw("d"), raw("e")));
      await(() -> failedUploads.get() > 3 || !store.isBuffering());
      assertTrue(stored > 0 && stored < 5);
      assertEquals(stored, store.pendingRecords());
      assertEquals(0, store.offer(List.of(raw("f"))));

      failure = null;
      await(() -> !store.isBuffering());
      assertDelivered(List.of("a\nb\nc\nd\n".substring(0, 2 * stored)), stored, 0);
    }
  }

  private void assertDelivered(List<String> blobs, int delivered, int refused) {
    assertEquals(blobs, uploaded);
    assertEquals(refused, parked.count(METRIC_NAME_SINK_ERROR_COUNT));
    assertEquals(delivered, parked.count(METRIC_NAME_SINK_OUTPUT_COUNT));
  }

  private BatchAzureBlobFlusher flusher() {
    return (BatchAzureBlobFlusher) ((SinkExecutionContext<?>) sink.getExecutionContext()).flusher();
  }

  private void start(Map<String, Object> encoding) throws Exception {
    BlobContainerClient container = mock(BlobContainerClient.class);
    when(container.getBlobClient(anyString()))
        .thenAnswer(
            ignored -> {
              BlobClient blob = mock(BlobClient.class);
              doAnswer(call -> upload(Path.of(call.<String>getArgument(0))))
                  .when(blob)
                  .uploadFromFile(anyString(), eq(true));
              return blob;
            });
    BlobServiceClient service = mock(BlobServiceClient.class);
    when(service.getBlobContainerClient("logs")).thenReturn(container);
    AzureClientFactory clients = mock(AzureClientFactory.class);
    when(clients.createBlobServiceClientFromAccountKey("account", "key")).thenReturn(service);
    sink =
        new AzureBlobSinkCommand(
            NODE_ID,
            parked.jobContext(),
            new JsonConfigParser<>(AzureBlobSinkDto.Config.class),
            new AzureBlobSinkConfigValidator(),
            clients) {
          @Override
          protected long spillRetryIntervalMillis() {
            return 50;
          }

          @Override
          BatchAzureBlobFlusher newFlusher(
              BatchAzureBlobFlusher.Target target,
              DlqWriter dlqWriter,
              JobContext jobContext,
              SinkCounters counters) {
            return new BatchAzureBlobFlusher(
                target,
                dlqWriter,
                jobContext,
                NODE_ID,
                counters.sinkOutputCounter(),
                counters.outputSizeCounter(),
                counters.sinkErrorCounter()) {
              @Override
              protected long retryDelayMillis(int attempt) {
                return 1;
              }
            };
          }
        };
    sink.parseAndValidateArg(
        Map.of("containerName", "logs", "credentialId", "credential", "encoding", encoding));
    sink.initialize(parked.metrics());
  }

  private Object upload(Path file) throws Exception {
    RuntimeException current = failure;
    if (current != null) {
      failedUploads.incrementAndGet();
      throw current;
    }
    if (!file.toString().endsWith(".parquet")) {
      uploaded.add(Files.readString(file));
      return null;
    }
    List<String> ids = new ArrayList<>();
    var reader = ParquetTestReader.rows(file.toFile());
    Group row;
    while ((row = reader.read()) != null) ids.add(String.valueOf(row.getInteger("id", 0)));
    uploaded.add(String.join(",", ids));
    return null;
  }

  private static BlobStorageException refusal(int status, String code) {
    HttpResponse response = mock(HttpResponse.class);
    when(response.getStatusCode()).thenReturn(status);
    when(response.getHeaders()).thenReturn(new HttpHeaders().set("x-ms-error-code", code));
    return new BlobStorageException(
        "https://account.blob.core.windows.net refused: " + code, response, null);
  }

  private static RecordFleakData raw(String text) {
    return (RecordFleakData) FleakData.wrap(Map.of("__raw__", text));
  }

  private static RecordFleakData priced(Object id, String value) {
    return (RecordFleakData) FleakData.wrap(Map.of("id", id, "value", value));
  }
}
