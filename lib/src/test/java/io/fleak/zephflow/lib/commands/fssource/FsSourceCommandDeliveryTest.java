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
package io.fleak.zephflow.lib.commands.fssource;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.commands.fssource.api.FsBackendRegistry;
import io.fleak.zephflow.lib.commands.fssource.backend.local.LocalFsBackend;
import io.fleak.zephflow.lib.commands.sink.HeldRecordsSink;
import io.fleak.zephflow.lib.deadletter.DeadLetter;
import io.fleak.zephflow.lib.dlq.DeadLetterNotStoredException;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FsSourceCommandDeliveryTest {

  private HttpServer server;
  private final Map<String, String> store = new ConcurrentHashMap<>();
  private String baseUrl;

  @BeforeEach
  void setUp() throws Exception {
    FsBackendRegistry.unregister("file");
    FsBackendRegistry.register(new LocalFsBackend());
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/state",
        exchange -> {
          String id = exchange.getRequestURI().getPath().substring("/state/".length());
          if ("POST".equals(exchange.getRequestMethod())) {
            try (InputStream inputStream = exchange.getRequestBody()) {
              store.put(id, new String(inputStream.readAllBytes(), StandardCharsets.UTF_8));
            }
            exchange.sendResponseHeaders(200, -1);
          } else {
            byte[] body = store.getOrDefault(id, "").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream outputStream = exchange.getResponseBody()) {
              outputStream.write(body);
            }
          }
          exchange.close();
        });
    server.start();
    baseUrl = "http://127.0.0.1:" + server.getAddress().getPort() + "/state";
  }

  @AfterEach
  void tearDown() {
    FsBackendRegistry.unregister("file");
    server.stop(0);
  }

  @Test
  void aFileWhoseRecordsTheSinkStillHeldWhenTheWorkerDiedIsReadAgain(@TempDir Path dir)
      throws Exception {
    writeFiles(dir, "a", "b");
    BufferingSink killed = new BufferingSink();
    killed.onAccept = value -> killed.killIf(value.equals("b"));

    assertThrows(WorkerKilled.class, () -> run(dir, killed));
    assertFalse(isCheckpointed(1), "evt_1 was never delivered");

    BufferingSink next = new BufferingSink();
    run(dir, next);
    assertEquals(List.of("a", "b"), next.delivered);
  }

  @Test
  void aFileIsCheckpointedOnceTheSinkHasDeliveredIt(@TempDir Path dir) throws Exception {
    writeFiles(dir, "a", "b", "c");
    BufferingSink sink = new BufferingSink();
    List<Boolean> checkpointedWhileReadingC = new ArrayList<>();
    sink.onAccept =
        value -> {
          if (value.equals("b")) {
            sink.flush();
          }
          if (value.equals("c")) {
            checkpointedWhileReadingC.add(isCheckpointed(1));
            checkpointedWhileReadingC.add(isCheckpointed(2));
          }
        };

    run(dir, sink);

    assertEquals(
        List.of(true, false),
        checkpointedWhileReadingC,
        "evt_1 was delivered by the flush during evt_2; evt_2 was still held");
    assertTrue(isCheckpointed(3));
  }

  record AbandonedWriteOutcome(List<Boolean> checkpointed, String runFailure) {}

  @Test
  void aFileWhoseWriteTheSinkGaveUpAtShutdownIsNeverCheckpointed(@TempDir Path dir)
      throws Exception {
    writeFiles(dir, "a", "b", "c");
    HeldRecordsSink sink =
        new HeldRecordsSink() {
          @Override
          public void accept(List<RecordFleakData> records) {
            if (records.getFirst().unwrap().get("v").equals("b")) {
              giveUpHeldWriteAtShutdown();
            }
            super.accept(records);
          }
        };

    String runFailure = "none";
    try {
      run(dir, sink);
    } catch (Exception e) {
      runFailure = e.getClass().getSimpleName();
    }

    assertEquals(
        new AbandonedWriteOutcome(List.of(false, false, false), "DeliveryNotConfirmedException"),
        new AbandonedWriteOutcome(
            List.of(isCheckpointed(1), isCheckpointed(2), isCheckpointed(3)), runFailure));
  }

  @Test
  void aBatchRunEndsAtTheFirstDeadLetterItCannotStore(@TempDir Path dir) throws Exception {
    writeFiles(dir, "a", "b");
    Files.writeString(dir.resolve(fileName(2)), "not json\n{\"v\":\"b\"}");
    BufferingSink sink = new BufferingSink();
    FsSourceCommand command = newCommand(dir);
    setDlqWriter(command, () -> {});

    assertThrows(DeadLetterNotStoredException.class, () -> command.execute("u", sink));

    assertEquals(List.of("a"), sink.held, "read on after the storage error");
    assertFalse(isCheckpointed(2));
  }

  @Test
  void aStopDuringAStorageOutageEndsTheRunWithoutTheFileInHand(@TempDir Path dir) throws Exception {
    writeFiles(dir, "a", "b");
    Files.writeString(dir.resolve(fileName(2)), "not json\n{\"v\":\"b\"}");
    FsSourceCommand command = newCommand(dir);
    setDlqWriter(command, command::requestStop);

    command.execute("u", new BufferingSink());

    assertTrue(isCheckpointed(1));
    assertFalse(isCheckpointed(2));
  }

  private static void setDlqWriter(FsSourceCommand command, Runnable beforeFailing) {
    ((FsSourceExecutionContext) command.getExecutionContext()).dlqWriter =
        new DlqWriter() {
          @Override
          protected void doWrite(DeadLetter deadLetter) {
            beforeFailing.run();
            throw new DeadLetterNotStoredException("storage down", null);
          }

          @Override
          public void open() {}

          @Override
          public void close() {}
        };
  }

  @Test
  void theSinkKeepsBatchingAcrossFiles(@TempDir Path dir) throws Exception {
    writeFiles(dir, "a", "b", "c");
    BufferingSink sink = new BufferingSink();

    run(dir, sink);

    assertEquals(1, sink.flushes, "one flush at the end of the run, not one per file");
    assertEquals(List.of("a", "b", "c"), sink.delivered);
    assertTrue(isCheckpointed(1) && isCheckpointed(3));
  }

  @Test
  void aPausedSourceHasDeliveredAndCheckpointedEveryFinishedFile(@TempDir Path dir)
      throws Exception {
    writeFiles(dir, "a", "b");
    FsSourceCommand command = newCommand(dir);
    BufferingSink sink = new BufferingSink();
    sink.onAccept = value -> command.requestPause();
    Thread thread =
        new Thread(
            () -> {
              try {
                command.execute("u", sink);
              } catch (Exception e) {
                throw new RuntimeException(e);
              }
            });

    thread.start();
    long deadline = System.nanoTime() + 10_000_000_000L;
    while (!command.isPaused()) {
      assertTrue(System.nanoTime() < deadline, "timed out waiting for the pause");
      Thread.sleep(10);
    }
    assertEquals(List.of("a"), sink.delivered);
    assertTrue(isCheckpointed(1));

    command.requestStop();
    thread.join(10_000);
    assertFalse(thread.isAlive());
  }

  /**
   * Writes the n-th value to {@code evt_<n>_at_0.log}. Every file has the same timestamp (0), so a
   * bucket's watermark never moves past a checkpointed file and the file stays listed in its
   * checkpoint, whichever bucket the random temp path hashes it to. Files of equal timestamp are
   * read in name order.
   */
  private static void writeFiles(Path dir, String... values) throws Exception {
    for (int i = 0; i < values.length; i++) {
      Files.writeString(dir.resolve(fileName(i + 1)), "{\"v\":\"" + values[i] + "\"}");
    }
  }

  private static String fileName(int fileNumber) {
    return "evt_" + fileNumber + "_at_0.log";
  }

  private boolean isCheckpointed(int fileNumber) {
    return store.values().stream().anyMatch(body -> body.contains(fileName(fileNumber)));
  }

  private FsSourceCommand newCommand(Path dir) {
    JobContext jobContext =
        JobContext.builder()
            .otherProperties(new HashMap<>(Map.of(JobContext.CHECKPOINT_URL, baseUrl)))
            .build();
    FsSourceCommand command = new FsSourceCommand("n", jobContext);
    command.parseAndValidateArg(
        Map.of(
            "backend",
            "file",
            "root",
            dir.toUri().toString(),
            "fileNameRegex",
            "evt_\\d+_at_(?<ts>\\d+)\\.log",
            "decoding",
            Decodings.autoCompressionConfig(Decodings.JSON_LINES)));
    command.initialize(new MetricClientProvider.NoopMetricClientProvider());
    return command;
  }

  private void run(Path dir, SourceEventAcceptor sink) throws Exception {
    newCommand(dir).execute("u", sink);
  }

  /** Stands in for the worker process dying: nothing after it runs, not even the sink's close. */
  private static final class WorkerKilled extends Error {}

  private static final class BufferingSink implements SourceEventAcceptor {
    final List<Object> held = new ArrayList<>();
    final List<Object> delivered = new ArrayList<>();
    Consumer<Object> onAccept = value -> {};
    int flushes;
    private long written;
    private long flushedThrough;

    @Override
    public void accept(List<RecordFleakData> records) {
      for (RecordFleakData record : records) {
        Object value = record.unwrap().get("v");
        onAccept.accept(value);
        held.add(value);
        written++;
      }
    }

    void killIf(boolean condition) {
      if (condition) {
        throw new WorkerKilled();
      }
    }

    void flush() {
      if (held.isEmpty()) {
        return;
      }
      delivered.addAll(held);
      held.clear();
      flushedThrough = written;
      flushes++;
    }

    @Override
    public DeliveryCheck markDelivery() {
      long mark = written;
      return new DeliveryCheck() {
        @Override
        public boolean isDelivered() {
          return flushedThrough >= mark;
        }

        @Override
        public void awaitDelivered() {
          if (flushedThrough < mark) {
            flush();
          }
        }
      };
    }

    @Override
    public void terminate() {
      flush();
    }
  }
}
