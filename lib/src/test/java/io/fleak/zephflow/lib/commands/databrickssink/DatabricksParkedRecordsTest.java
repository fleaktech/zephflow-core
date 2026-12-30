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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.parquet.example.data.Group;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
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
  private boolean cleanupAfterCopy = true;
  private Map<String, String> copyOptions = Map.of();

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

    assertDelivered(List.of(1, 2, 3), 0);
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

    assertDelivered(List.of(1, 2, 3), 0);
  }

  @ParameterizedTest
  @CsvSource({
    ",",
    "42P01, TABLE_OR_VIEW_NOT_FOUND",
    "42501, INSUFFICIENT_PERMISSIONS",
    "42KDG, COPY_INTO_SCHEMA_MISMATCH_WITH_TARGET_TABLE",
    "22005, DELTA_FAILED_TO_MERGE_FIELDS",
    "22000, STAGING_PATH_CURRENTLY_INACCESSIBLE",
    "22022, INVALID_CONF_VALUE",
    "22023, CONFIG_VALUE_REJECTED",
    "22007, INVALID_DATETIME_PATTERN",
    "23502, DELTA_MISSING_NOT_NULL_COLUMN_VALUE",
    "23502,",
    "KD001, FAILED_READ_FILE",
    "42K03, DELTA_LOG_FILE_NOT_FOUND",
    "42K03, DELTA_TRUNCATED_TRANSACTION_LOG",
    "42K03, DELTA_FILE_NOT_FOUND_DETAILED",
    "42K03,"
  })
  void recordsStayParkedAndTheReasonIsShownWhileTheTableRefusesEveryRecord(
      String sqlState, String condition) throws Exception {
    workspace.refuse(sqlState, condition, 1, 2, 3);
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
      assertEquals(1, workspace.uploadedFolders.size());
    }

    workspace.refusedIds = Set.of();
    awaitDrained(sink);
    assertDelivered(List.of(1, 2, 3), 0);
  }

  @ParameterizedTest
  @CsvSource({
    "23001, CHECK_CONSTRAINT_VIOLATION",
    "23001, DELTA_VIOLATE_CONSTRAINT_WITH_VALUES",
    "23502, DELTA_NOT_NULL_CONSTRAINT_VIOLATED",
    "22001, DELTA_EXCEED_CHAR_VARCHAR_LIMIT",
    "22003, CAST_OVERFLOW_IN_TABLE_INSERT",
    "22018, CAST_INVALID_INPUT",
    "23001,"
  })
  void aRecordTheTableRefusesIsGivenUpAndTheOthersAreLoadedOnce(String sqlState, String condition)
      throws Exception {
    workspace.refuse(sqlState, condition, BAD);
    parked.park(records(1, BAD, 3, 4, 5));
    start();
    awaitDrained(sink);

    assertDelivered(List.of(1, 3, 4, 5), 1);
  }

  @Test
  void aCopyWhoseAnswerIsLostIsSentAgainFromTheSameFolder() throws Exception {
    workspace.loseCopyAnswers = true;
    parked.park(records(1, 2, 3));
    start();
    await(() -> workspace.copySubmissions.get() > 5 || !storeOf(sink).isBuffering());
    assertEquals(3, storeOf(sink).pendingRecords());
    storeOf(sink).offer(records(4));
    workspace.loseCopyAnswers = false;
    awaitDrained(sink);

    assertDelivered(List.of(1, 2, 3, 4), 0);
    assertEquals(2, workspace.uploadedFolders.size());
  }

  @Test
  void aCopyWhoseAnswerIsLostLoadsOnceAlthoughTheOptionsForceAReload() throws Exception {
    copyOptions = Map.of("force", "true", "mergeSchema", "true");
    workspace.loseCopyAnswers = true;
    parked.park(records(1, 2, 3));
    start();
    await(() -> workspace.copySubmissions.get() > 5 || !storeOf(sink).isBuffering());
    workspace.loseCopyAnswers = false;
    awaitDrained(sink);

    assertDelivered(List.of(1, 2, 3), 0);
  }

  @Test
  void recordsStoredDuringAnOutageAreLoadedTogether() throws Exception {
    workspace.failure = new DatabricksException("Connection refused");
    workspace.failsOn = "COPY";
    parked.park(records(1));
    start();
    for (int id = 2; id <= 5; id++) {
      int failed = workspace.failures.size();
      storeOf(sink).offer(records(id));
      await(() -> workspace.failures.size() > failed + 1);
    }
    workspace.failure = null;
    awaitDrained(sink);

    assertDelivered(List.of(1, 2, 3, 4, 5), 0);
    assertEquals(2, workspace.uploadedFolders.size());
  }

  @Test
  void filesThatDisappearFromTheVolumeAreUploadedAgain() throws Exception {
    workspace.failure = new DatabricksException("Connection refused");
    workspace.failsOn = "COPY";
    parked.park(records(1, 2, 3));
    start();
    await(() -> workspace.failures.size() > 1);
    workspace.volume.clear();
    workspace.failure = null;
    awaitDrained(sink);

    assertDelivered(List.of(1, 2, 3), 0);
    assertEquals(2, workspace.uploadedFolders.size());
    assertEquals(workspace.uploadedFolders, workspace.deletedFolders);
  }

  @Test
  void leavingOutForceDoesNotLetTheTableSchemaChange() throws Exception {
    copyOptions = Map.of("FORCE", "true");
    parked.park(records(1, 2, 3));
    start();
    awaitDrained(sink);

    assertDelivered(List.of(1, 2, 3), 0);
    assertEquals(2, workspace.statements.size());
    for (String sql : workspace.statements) {
      assertTrue(sql.contains("COPY_OPTIONS (\n  'FORCE' = 'false'\n)"), sql);
    }
  }

  @Test
  void aCopyThatMayStillRunIsAwaitedInsteadOfSentAgain() throws Exception {
    workspace.copiesStayPending = true;
    workspace.failure = new DatabricksError("TEMPORARILY_UNAVAILABLE", "down", 503);
    workspace.failsOn = "STATUS";
    parked.park(records(1, 2, 3));
    start();
    await(() -> workspace.failures.size() > 5 || !storeOf(sink).isBuffering());
    assertEquals(3, storeOf(sink).pendingRecords());
    workspace.failure = null;
    awaitDrained(sink);

    assertDelivered(List.of(1, 2, 3), 0);
    assertEquals(1, workspace.copySubmissions.get());
  }

  @Test
  void aStatementDatabricksNoLongerKnowsIsSentAgainFromTheSameFolder() throws Exception {
    workspace.copiesStayPending = true;
    workspace.failure = new DatabricksError("NOT_FOUND", "no such statement", 404);
    workspace.failsOn = "STATUS";
    parked.park(records(1, 2, 3));
    start();
    await(() -> workspace.failures.size() > 1 || !storeOf(sink).isBuffering());
    workspace.copiesStayPending = false;
    awaitDrained(sink);

    assertDelivered(List.of(1, 2, 3), 0);
    assertEquals(1, workspace.uploadedFolders.size());
  }

  @Test
  void aRecordOnlyTheCopyRefusesIsGivenUpAndTheOthersAreLoadedOnce() throws Exception {
    workspace.refuse("23001", "CHECK_CONSTRAINT_VIOLATION", BAD);
    workspace.refusesOn = "COPY";
    parked.park(records(1, BAD, 3, 4, 5));
    start();
    awaitDrained(sink);

    assertDelivered(List.of(1, 3, 4, 5), 1);
  }

  @Test
  void aCopyThatFailsForEveryRecordLeavesOneFolderInTheVolume() throws Exception {
    workspace.refuse("42501", "INSUFFICIENT_PERMISSIONS", 1, 2, 3);
    workspace.refusesOn = "COPY";
    parked.park(records(1, 2, 3));
    start();
    await(() -> workspace.copySubmissions.get() > 5 || !storeOf(sink).isBuffering());
    assertEquals(3, storeOf(sink).pendingRecords());
    assertEquals(1, workspace.volume.size());
    workspace.refusedIds = Set.of();
    awaitDrained(sink);

    assertDelivered(List.of(1, 2, 3), 0);
  }

  @Test
  void aCopyThatFailedAfterItsCommitCountsAsLoaded() throws Exception {
    workspace.failsAfterCommit = true;
    parked.park(records(1, 2, 3));
    start();
    await(() -> workspace.copySubmissions.get() > 5 || !storeOf(sink).isBuffering());

    assertDelivered(List.of(1, 2, 3), 0);
    assertEquals(1, workspace.copySubmissions.get());
  }

  @Test
  void anOutageLeavesNoLocalFilesWhenTheirCleanupIsOff() throws Exception {
    cleanupAfterCopy = false;
    workspace.failure = new DatabricksException("Connection refused");
    workspace.failsOn = "VALIDATE";
    parked.park(records(1, 2, 3));
    start();
    await(() -> workspace.failures.size() > 5 || !storeOf(sink).isBuffering());
    workspace.failure = null;
    awaitDrained(sink);

    try (var files = Files.list(temporaryDirectory())) {
      assertEquals(List.of(), files.toList());
    }
    assertEquals(List.of(1, 2, 3), workspace.loaded);
  }

  @Test
  void findingBadRecordsGoesOnWhereAnOperationalFailureStoppedIt() throws Exception {
    workspace.refuse("23001", "CHECK_CONSTRAINT_VIOLATION", 1, 3, 5, 7, 9);
    workspace.failsEveryNinthValidation = true;
    parked.park(records(IntStream.rangeClosed(1, 10).toArray()));
    start();
    await(() -> workspace.validationCalls.get() > 60 || !storeOf(sink).isBuffering());

    assertDelivered(List.of(2, 4, 6, 8, 10), 5);
  }

  @Test
  void aBadRecordInAChunkThatCannotBeCopiedYetIsCountedOnceAndNothingIsCopiedTwice()
      throws Exception {
    workspace.refuse("23001", "CHECK_CONSTRAINT_VIOLATION", BAD);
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

    assertDelivered(List.of(1, 3, 4, 5), 2);
  }

  @Test
  void everyRecordOfAChunkRefusedForItsContentDoesNotBlockTheNextChunk() throws Exception {
    workspace.refuse("23001", "CHECK_CONSTRAINT_VIOLATION", IntStream.rangeClosed(1, 10).toArray());
    parked.park(records(IntStream.rangeClosed(1, 12).toArray()));
    start();
    awaitDrained(sink);

    assertDelivered(List.of(11, 12), 10);
  }

  @Test
  void aRestartDuringTheOutageLosesNothing() throws Exception {
    workspace.failure = new DatabricksException("Connection refused");
    workspace.failsOn = "VALIDATE";
    parked.park(records(1, 2, 3));
    start();
    await(() -> workspace.failures.size() > 2 || !storeOf(sink).isBuffering());
    sink.terminate();
    // A call to a workspace that is down could use up the time the other sinks have to close
    assertEquals(Set.of(), workspace.deletedFolders);
    assertEquals(1, workspace.volume.size());
    workspace.volume.clear();

    workspace.failure = null;
    start();
    awaitDrained(sink);

    assertDelivered(List.of(1, 2, 3), 0);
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

    assertDelivered(List.of(1, 2, 3), 0);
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
      assertDelivered(IntStream.rangeClosed(1, stored).boxed().toList(), 0);
    }
  }

  private void assertDelivered(List<Integer> loaded, int refused) {
    assertEquals(loaded, workspace.loaded);
    assertEquals(Set.of(), workspace.volume.keySet());
    assertEquals(refused, parked.count(METRIC_NAME_SINK_ERROR_COUNT));
    assertEquals(loaded.size(), parked.count(METRIC_NAME_SINK_OUTPUT_COUNT));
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
            .cleanupAfterCopy(cleanupAfterCopy)
            .copyOptions(copyOptions)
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

  /** Answers the SDK calls of the sink; a COPY INTO skips a folder it already loaded. */
  private static final class Workspace {
    final WorkspaceClient client = mock(WorkspaceClient.class);
    final Map<String, List<Integer>> volume = new ConcurrentHashMap<>();
    final Set<String> uploadedFolders = ConcurrentHashMap.newKeySet();
    final Set<String> deletedFolders = ConcurrentHashMap.newKeySet();
    final List<String> statements = new CopyOnWriteArrayList<>();
    final Set<String> loadedFolders = ConcurrentHashMap.newKeySet();
    final List<Integer> loaded = new CopyOnWriteArrayList<>();
    final List<String> failures = new CopyOnWriteArrayList<>();
    final List<List<Integer>> validations = new CopyOnWriteArrayList<>();
    final AtomicInteger validationCalls = new AtomicInteger();
    final AtomicInteger copySubmissions = new AtomicInteger();
    volatile RuntimeException failure;
    volatile String failsOn;
    volatile String refusal;
    volatile String condition;
    volatile String refusesOn = "VALIDATE";
    volatile Set<Integer> refusedIds = Set.of();
    volatile boolean loseCopyAnswers;
    volatile boolean copiesStayPending;
    volatile boolean failsAfterCommit;
    volatile boolean failsEveryNinthValidation;

    Workspace() {
      FilesAPI files = mock(FilesAPI.class);
      StatementExecutionAPI statementApi = mock(StatementExecutionAPI.class);
      when(client.files()).thenReturn(files);
      when(client.statementExecution()).thenReturn(statementApi);
      when(files.listDirectoryContents(any(String.class))).thenReturn(List.of());
      doAnswer(
              call -> {
                deletedFolders.add(call.getArgument(0));
                return volume.remove(call.<String>getArgument(0));
              })
          .when(files)
          .deleteDirectory(any(String.class));
      doAnswer(call -> upload(call.getArgument(0))).when(files).upload(any(UploadRequest.class));
      when(statementApi.executeStatement(any(ExecuteStatementRequest.class)))
          .thenAnswer(call -> execute(call.<ExecuteStatementRequest>getArgument(0).getStatement()));
      when(statementApi.getStatement(any(String.class)))
          .thenAnswer(
              ignored -> {
                failIfDown("STATUS");
                return answer(StatementState.SUCCEEDED, null, null);
              });
    }

    void refuse(String sqlState, String condition, int... ids) {
      refusal = sqlState;
      this.condition = condition;
      refusedIds = Set.copyOf(Arrays.stream(ids).boxed().toList());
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
        String folder = path.substring(0, path.lastIndexOf('/'));
        uploadedFolders.add(folder);
        volume.computeIfAbsent(folder, ignored -> new ArrayList<>()).addAll(ids);
      } finally {
        Files.delete(file);
      }
      return null;
    }

    private StatementResponse execute(String sql) {
      String step = sql.contains("VALIDATE") ? "VALIDATE" : "COPY";
      statements.add(sql);
      failIfDown(step);
      String from = sql.substring(sql.indexOf("FROM '") + 6);
      String folder = from.substring(0, from.indexOf("/*.parquet"));
      List<Integer> ids = volume.get(folder);
      if (ids == null) {
        return answer(StatementState.FAILED, "42K03", "PATH_NOT_FOUND");
      }
      int rows = 0;
      boolean refused = step.equals(refusesOn) && !Collections.disjoint(ids, refusedIds);
      if (step.equals("VALIDATE")) {
        if (validationCalls.incrementAndGet() % 9 == 0 && failsEveryNinthValidation) {
          throw new DatabricksError("TEMPORARILY_UNAVAILABLE", "down", 503);
        }
        validations.add(List.copyOf(ids));
      } else {
        copySubmissions.incrementAndGet();
        if (!refused && (loadedFolders.add(folder) || sql.contains("'force' = 'true'"))) {
          loaded.addAll(ids);
          rows = ids.size();
        }
        if (loseCopyAnswers) throw new DatabricksException("Read timed out");
        if (copiesStayPending) return answer(StatementState.PENDING, null, null);
        if (failsAfterCommit) {
          return answer(StatementState.FAILED, "2DKD0", "DELTA_POST_COMMIT_HOOK_FAILED");
        }
      }
      return refused ? answer(StatementState.FAILED, refusal, condition) : loadedRows(rows);
    }

    private static StatementResponse loadedRows(int rows) {
      return answer(StatementState.SUCCEEDED, null, null)
          .setManifest(
              new ResultManifest()
                  .setSchema(
                      new ResultSchema()
                          .setColumns(List.of(new ColumnInfo().setName("num_inserted_rows")))))
          .setResult(new ResultData().setDataArray(List.of(List.of(String.valueOf(rows)))));
    }

    private static StatementResponse answer(
        StatementState state, String sqlState, String condition) {
      StatementStatus status = new StatementStatus().setState(state).setSqlState(sqlState);
      if (state == StatementState.FAILED) {
        status.setError(
            new ServiceError()
                .setErrorCode(ServiceErrorCode.BAD_REQUEST)
                .setMessage(condition == null ? "refused" : "[" + condition + "] refused"));
      }
      return new StatementResponse().setStatementId("statement").setStatus(status);
    }
  }
}
