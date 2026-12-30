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
package io.fleak.zephflow.lib.commands.databrickssink;

import static io.fleak.zephflow.lib.commands.sink.ParkedRecords.*;
import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static io.fleak.zephflow.lib.utils.MiscUtils.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import com.databricks.sdk.WorkspaceClient;
import com.databricks.sdk.core.DatabricksError;
import com.databricks.sdk.core.DatabricksException;
import com.databricks.sdk.service.files.FilesAPI;
import com.databricks.sdk.service.files.UploadRequest;
import com.databricks.sdk.service.sql.*;
import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.JsonConfigParser;
import io.fleak.zephflow.lib.commands.sink.ChronicleStoreForward;
import io.fleak.zephflow.lib.commands.sink.ParkedRecords;
import io.fleak.zephflow.lib.credentials.DatabricksCredential;
import io.fleak.zephflow.lib.parquet.ParquetTestReader;
import io.fleak.zephflow.lib.utils.BoundedLogCapture;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.parquet.example.data.Group;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

/** Records on disk are replayed by the real sink, store and classifier to a fake workspace. */
@Timeout(60)
class DatabricksParkedRecordsTest {
  private static final int BAD = 2;

  @TempDir Path directory;
  private final Workspace workspace = new Workspace();
  private ParkedRecords parked;
  private DatabricksSinkCommand sink;

  @BeforeEach
  void setUp() {
    parked =
        new ParkedRecords(
            directory,
            Map.of(
                "credential",
                DatabricksCredential.builder()
                    .host("https://example.cloud.databricks.com")
                    .clientId("client")
                    .clientSecret("secret")
                    .build(),
                JobContext.REMOTE_CHECKS_ON_THE_WORKER,
                new ArrayList<>(List.of(NODE_ID))));
  }

  @AfterEach
  void stop() throws Exception {
    workspace.failure = null;
    if (sink != null) sink.terminate();
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 401, 403, 404, 408, 429, 503})
  void recordsStayParkedWhileTheWorkspaceIsDown(int status) throws Exception {
    workspace.failure =
        status == 0
            ? new DatabricksException("Connection refused")
            : new DatabricksError("ERROR", "refused", status);
    workspace.failsOn = "VALIDATE";
    parked.park(records(1, 2, 3));
    start();

    await(() -> workspace.failures.size() > 5 || !storeOf(sink).isBuffering());
    assertEquals(3, storeOf(sink).pendingRecords());
    workspace.failure = null;
    awaitDrained(sink);

    assertDelivered(List.of(List.of(1, 2, 3)), 0);
    assertEquals(workspace.failures.size(), parked.count(METRIC_NAME_SINK_WRITE_FAILURE_COUNT));
  }

  @ParameterizedTest
  @ValueSource(strings = {"UPLOAD", "COPY"})
  void recordsStayParkedWhenTheWorkspaceGoesDownDuringADelivery(String step) throws Exception {
    workspace.failure = new DatabricksError("TEMPORARILY_UNAVAILABLE", "down", 503);
    workspace.failsOn = step;
    parked.park(records(1, 2, 3));
    start();

    await(() -> workspace.failures.size() > 3 || !storeOf(sink).isBuffering());
    assertEquals(3, storeOf(sink).pendingRecords());
    workspace.failure = null;
    awaitDrained(sink);

    assertDelivered(List.of(List.of(1, 2, 3)), 0);
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"42P01", "42501", "42KDG", "22005", "22KD3", "28000", "KD001", "XXKDA"})
  void recordsStayParkedAndTheReasonIsShownWhileTheTableRefusesEveryRecord(String sqlState)
      throws Exception {
    workspace.refusal = sqlState;
    workspace.refusedIds = Set.of(1, 2, 3);
    parked.park(records(1, 2, 3));
    try (BoundedLogCapture logs = new BoundedLogCapture(ChronicleStoreForward.class)) {
      start();
      await(() -> workspace.validations.size() > 5 || !storeOf(sink).isBuffering());
      assertEquals(3, storeOf(sink).pendingRecords());
      assertEquals(Set.of(List.of(1, 2, 3)), Set.copyOf(workspace.validations));
      assertTrue(parked.count(METRIC_NAME_SINK_WRITE_FAILURE_COUNT) >= 5);
      assertFalse(
          logs.linesContaining(
                  "keeping 3 records and retrying: COPY INTO validation failed: "
                      + "COPY INTO failed with state FAILED (BAD_REQUEST"
                      + (sqlState == null ? ")" : ", SQLSTATE " + sqlState + ")"))
              .isEmpty());
    }

    workspace.refusedIds = Set.of();
    awaitDrained(sink);
    assertDelivered(List.of(List.of(1, 2, 3)), 0);
  }

  @ParameterizedTest
  @ValueSource(strings = {"23001", "23502", "22003", "22018"})
  void aRecordTheTableRefusesIsGivenUpAndTheOthersAreCopiedOnce(String sqlState) throws Exception {
    workspace.refusal = sqlState;
    workspace.refusedIds = Set.of(BAD);
    parked.park(records(1, BAD, 3, 4, 5));
    start();
    awaitDrained(sink);

    assertDelivered(List.of(List.of(1, 3, 4, 5)), 1);
  }

  @Test
  void aBadRecordInAChunkThatCannotBeCopiedYetIsCountedOnceAndNothingIsCopiedTwice()
      throws Exception {
    workspace.refusal = "23001";
    workspace.refusedIds = Set.of(BAD);
    workspace.failure = new DatabricksError("TEMPORARILY_UNAVAILABLE", "down", 503);
    workspace.failsOn = "COPY";
    List<RecordFleakData> records = new ArrayList<>(records(1, BAD, 3));
    records.add((RecordFleakData) FleakData.wrap(Map.of("id", "not a number")));
    records.addAll(records(4, 5));
    parked.park(records);
    start();

    await(() -> workspace.failures.size() > 3 || !storeOf(sink).isBuffering());
    assertEquals(6, storeOf(sink).pendingRecords());
    assertEquals(0, parked.count(METRIC_NAME_SINK_ERROR_COUNT));
    workspace.failure = null;
    awaitDrained(sink);

    assertDelivered(List.of(List.of(1, 3, 4, 5)), 2);
  }

  @Test
  void everyRecordOfAChunkRefusedForItsContentDoesNotBlockTheNextChunk() throws Exception {
    workspace.refusal = "23001";
    workspace.refusedIds = Set.copyOf(IntStream.rangeClosed(1, 10).boxed().toList());
    parked.park(records(IntStream.rangeClosed(1, 12).toArray()));
    start();
    awaitDrained(sink);

    assertDelivered(List.of(List.of(11, 12)), 10);
  }

  @Test
  void aRestartDuringTheOutageLosesNothing() throws Exception {
    workspace.failure = new DatabricksException("Connection refused");
    workspace.failsOn = "VALIDATE";
    parked.park(records(1, 2, 3));
    start();
    await(() -> workspace.failures.size() > 2 || !storeOf(sink).isBuffering());
    sink.terminate();

    workspace.failure = null;
    start();
    awaitDrained(sink);

    assertDelivered(List.of(List.of(1, 2, 3)), 0);
  }

  @Test
  void recordsStayParkedWhileTheDiskRefusesTheTemporaryFile() throws Exception {
    start();
    Path temporary = temporaryDirectory();
    refuseWrites(temporary, true);
    try {
      storeOf(sink).offer(records(1, 2, 3));
      await(
          () ->
              parked.count(METRIC_NAME_SINK_WRITE_FAILURE_COUNT) > 5
                  || !storeOf(sink).isBuffering());
      assertEquals(3, storeOf(sink).pendingRecords());
    } finally {
      refuseWrites(temporary, false);
    }
    awaitDrained(sink);

    assertDelivered(List.of(List.of(1, 2, 3)), 0);
  }

  @Test
  void aFullStoreRefusesNewRecordsAndStillDeliversTheParkedOnes() throws Exception {
    workspace.failure = new DatabricksException("Connection refused");
    workspace.failsOn = "VALIDATE";
    start();
    try (ChronicleStoreForward store = parked.smallStoreFor(sink, 40)) {
      int stored = store.offer(records(1, 2, 3, 4, 5, 6, 7, 8));
      await(() -> workspace.failures.size() > 5 || !store.isBuffering());
      assertTrue(stored > 0 && stored < 8);
      assertEquals(stored, store.pendingRecords());
      assertEquals(0, store.offer(records(9)));

      workspace.failure = null;
      await(() -> !store.isBuffering());
      assertDelivered(List.of(IntStream.rangeClosed(1, stored).boxed().toList()), 0);
    }
  }

  private void assertDelivered(List<List<Integer>> copies, int refused) {
    assertEquals(copies, workspace.copies);
    assertEquals(refused, parked.count(METRIC_NAME_SINK_ERROR_COUNT));
    assertEquals(
        copies.stream().mapToInt(List::size).sum(), parked.count(METRIC_NAME_SINK_OUTPUT_COUNT));
  }

  private Path temporaryDirectory() throws IllegalAccessException {
    Object flusher =
        ((io.fleak.zephflow.lib.commands.sink.SinkExecutionContext<?>) sink.getExecutionContext())
            .flusher();
    return (Path) FieldUtils.readField(flusher, "tempDirectory", true);
  }

  private void start() throws Exception {
    sink =
        new DatabricksSinkCommand(
            NODE_ID,
            parked.jobContext(),
            new JsonConfigParser<>(DatabricksSinkDto.Config.class),
            new DatabricksSinkConfigValidator()) {
          @Override
          protected long spillRetryIntervalMillis() {
            return 50;
          }
        };
    DatabricksSinkDto.Config config =
        DatabricksSinkDto.Config.builder()
            .databricksCredentialId("credential")
            .volumePath("/Volumes/test/default/landing")
            .tableName("test.default.events")
            .warehouseId("warehouse")
            .avroSchema(
                Map.of(
                    "type", "record",
                    "name", "Event",
                    "fields", List.of(Map.of("name", "id", "type", "int"))))
            .batchSize(10)
            .flushIntervalMillis(60_000)
            .cleanupAfterCopy(true)
            .build();
    sink.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));
    try (MockedStatic<DatabricksClientFactory> clients =
        mockStatic(DatabricksClientFactory.class)) {
      clients.when(() -> DatabricksClientFactory.createClient(any())).thenReturn(workspace.client);
      sink.initialize(parked.metrics());
    }
  }

  private static List<RecordFleakData> records(int... ids) {
    return Arrays.stream(ids)
        .mapToObj(id -> (RecordFleakData) FleakData.wrap(Map.of("id", id)))
        .toList();
  }

  /** Answers the SDK calls of the sink from the uploaded files. */
  private static final class Workspace {
    final WorkspaceClient client = mock(WorkspaceClient.class);
    final Map<String, List<Integer>> uploads = new ConcurrentHashMap<>();
    final List<String> failures = new CopyOnWriteArrayList<>();
    final List<List<Integer>> validations = new CopyOnWriteArrayList<>();
    final List<List<Integer>> copies = new CopyOnWriteArrayList<>();
    volatile RuntimeException failure;
    volatile String failsOn;
    volatile String refusal;
    volatile Set<Integer> refusedIds = Set.of();

    Workspace() {
      FilesAPI files = mock(FilesAPI.class);
      StatementExecutionAPI statements = mock(StatementExecutionAPI.class);
      when(client.files()).thenReturn(files);
      when(client.statementExecution()).thenReturn(statements);
      when(files.listDirectoryContents(any(String.class))).thenReturn(List.of());
      doAnswer(call -> upload(call.getArgument(0))).when(files).upload(any(UploadRequest.class));
      when(statements.executeStatement(any(ExecuteStatementRequest.class)))
          .thenAnswer(call -> execute(call.<ExecuteStatementRequest>getArgument(0).getStatement()));
    }

    private void failIfDown(String step) {
      RuntimeException current = failure;
      if (current != null && step.equals(failsOn)) {
        failures.add(step);
        throw current;
      }
    }

    private Object upload(UploadRequest request) throws Exception {
      failIfDown("UPLOAD");
      Path file = Files.createTempFile("uploaded", ".parquet");
      try {
        Files.write(file, request.getContents().readAllBytes());
        List<Integer> ids = new ArrayList<>();
        var reader = ParquetTestReader.rows(file.toFile());
        Group row;
        while ((row = reader.read()) != null) ids.add(row.getInteger("id", 0));
        String path = request.getFilePath();
        uploads
            .computeIfAbsent(path.substring(0, path.lastIndexOf('/')), ignored -> new ArrayList<>())
            .addAll(ids);
      } finally {
        Files.delete(file);
      }
      return null;
    }

    private StatementResponse execute(String sql) {
      boolean validation = sql.contains("VALIDATE");
      failIfDown(validation ? "VALIDATE" : "COPY");
      String from = sql.substring(sql.indexOf("FROM '") + 6);
      List<Integer> ids = List.copyOf(uploads.get(from.substring(0, from.indexOf("/*.parquet"))));
      (validation ? validations : copies).add(ids);
      StatementStatus status = new StatementStatus().setState(StatementState.SUCCEEDED);
      if (validation && !Collections.disjoint(ids, refusedIds)) {
        status =
            new StatementStatus()
                .setState(StatementState.FAILED)
                .setSqlState(refusal)
                .setError(
                    new ServiceError()
                        .setErrorCode(ServiceErrorCode.BAD_REQUEST)
                        .setMessage("refused"));
      }
      return new StatementResponse()
          .setStatementId("statement")
          .setStatus(status)
          .setManifest(
              new ResultManifest()
                  .setSchema(
                      new ResultSchema()
                          .setColumns(List.of(new ColumnInfo().setName("num_inserted_rows")))))
          .setResult(new ResultData().setDataArray(List.of(List.of(String.valueOf(ids.size())))));
    }
  }
}
