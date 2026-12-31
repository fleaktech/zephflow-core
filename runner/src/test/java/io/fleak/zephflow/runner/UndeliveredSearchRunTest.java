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
package io.fleak.zephflow.runner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import io.fleak.zephflow.api.CommandFactory;
import io.fleak.zephflow.api.CommandType;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.RecordsNotDeliveredException;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.dlq.DlqWriterFactory;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition;
import io.fleak.zephflow.runner.dag.AdjacencyListDagDefinition.DagNode;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** An Elasticsearch search, which never commits, into a sink that cannot deliver at the end. */
class UndeliveredSearchRunTest {

  @Test
  void theRunFailsWhenSplunkIsDown() throws Exception {
    int refusingPort;
    try (ServerSocket socket = new ServerSocket(0)) {
      refusingPort = socket.getLocalPort();
    }
    assertRunFails(
        "splunkhecsink",
        Map.of(
            "hecUrl",
            "http://127.0.0.1:" + refusingPort + "/services/collector/event",
            "credentialId",
            "hec",
            "encoding",
            Map.of("format", Map.of("type", "json", "mode", "object")),
            "batchSize",
            500,
            "flushIntervalMillis",
            60_000));
  }

  /** It gives up on the batch before the source stops waiting. */
  @Test
  void theRunFailsWhenAzureRefusesTheUpload() throws Exception {
    HttpServer azure =
        server(
            exchange -> {
              exchange.getRequestBody().readAllBytes();
              exchange.getResponseHeaders().add("x-ms-error-code", "AuthorizationFailure");
              exchange.sendResponseHeaders(403, -1);
              exchange.close();
            });
    try {
      assertRunFails(
          "azureblobsink",
          Map.of(
              "containerName",
              "events",
              "connectionString",
              "DefaultEndpointsProtocol=http;AccountName=account;AccountKey="
                  + Base64.getEncoder().encodeToString(new byte[64])
                  + ";BlobEndpoint=http://127.0.0.1:"
                  + azure.getAddress().getPort()
                  + "/account;",
              "encoding",
              Map.of("format", Map.of("type", "json", "mode", "lines"))));
    } finally {
      azure.stop(0);
    }
  }

  /** The rejection arrives once the run is ending, so only the last take can report it. */
  @Test
  void aRecordRejectedWhileTheRunEndsIsDeadLettered() throws Exception {
    BufferingTestSink sink = new BufferingTestSink(100, "too-large");
    NoSourceDagRunner[] runner = new NoSourceDagRunner[1];
    sink.beforeSending = hosts -> runner[0].prepareForTermination(Instant.now().plusSeconds(10));
    Map<String, CommandFactory> factories = new HashMap<>(DagExecutor.loadCommands());
    factories.put(
        "testsink",
        new CommandFactory() {
          @Override
          public OperatorCommand createCommand(String nodeId, JobContext jobContext) {
            return sink;
          }

          @Override
          public CommandType commandType() {
            return CommandType.SINK;
          }
        });
    DlqWriter dlq = mock(DlqWriter.class);

    try (var writers = mockStatic(DlqWriterFactory.class);
        var hooks =
            mockConstruction(
                ShutdownFlushHook.class,
                (hook, construction) ->
                    runner[0] = (NoSourceDagRunner) construction.arguments().get(1))) {
      writers
          .when(() -> DlqWriterFactory.createDlqWriter(any(), any(), any(), any()))
          .thenReturn(dlq);
      run(
          "testsink",
          Map.of(),
          JobContext.S3DlqConfig.builder().region("r").bucket("b").build(),
          factories);
    }

    assertEquals(List.of(List.of("small", "too-large")), sink.sent);
    verify(dlq, times(1)).writeToDlq(anyLong(), any(), eq("too large"), eq("sink"));
  }

  private static void assertRunFails(String sinkCommand, Map<String, Object> sinkConfig) {
    RecordsNotDeliveredException failure =
        assertThrows(
            RecordsNotDeliveredException.class,
            () -> run(sinkCommand, sinkConfig, null, DagExecutor.loadCommands()));

    assertEquals(
        "The run ended with records that were neither delivered nor dead-lettered: sink sink ("
            + sinkCommand
            + ") did not confirm the delivery of 2 records",
        failure.getMessage());
  }

  private static void run(
      String sinkCommand,
      Map<String, Object> sinkConfig,
      JobContext.DlqConfig dlqConfig,
      Map<String, CommandFactory> factories)
      throws Exception {
    HttpServer elasticsearch =
        server(
            exchange -> {
              exchange.getRequestBody().readAllBytes();
              boolean first = exchange.getRequestURI().getPath().startsWith("/events/");
              String hits =
                  first
                      ? """
                      {"_id":"1","_index":"events","_source":{"host":"small"}},
                      {"_id":"2","_index":"events","_source":{"host":"too-large"}}"""
                      : "";
              byte[] body =
                  ("{\"_scroll_id\":\"s\",\"hits\":{\"hits\":[" + hits + "]}}")
                      .getBytes(StandardCharsets.UTF_8);
              exchange.sendResponseHeaders(200, body.length);
              exchange.getResponseBody().write(body);
              exchange.close();
            });
    DagNode source =
        DagNode.builder()
            .id("source")
            .commandName("elasticsearchsource")
            .config(
                Map.of(
                    "host",
                    "http://127.0.0.1:" + elasticsearch.getAddress().getPort(),
                    "index",
                    "events"))
            .outputs(List.of("sink"))
            .build();
    DagNode sink =
        DagNode.builder()
            .id("sink")
            .commandName(sinkCommand)
            .config(sinkConfig)
            .outputs(List.of())
            .build();
    JobContext context =
        JobContext.builder()
            .otherProperties(
                new HashMap<>(
                    Map.of(
                        "hec",
                        new HashMap<>(Map.of("key", "token")),
                        JobContext.FLAG_SKIP_RAW_DATA_SAMPLING,
                        true)))
            .dlqConfig(dlqConfig)
            .build();
    JobConfig job =
        JobConfig.builder()
            .dagDefinition(
                AdjacencyListDagDefinition.builder()
                    .jobContext(context)
                    .dag(List.of(source, sink))
                    .build())
            .jobId("job")
            .environment("env")
            .service("service")
            .build();

    try {
      DagExecutor.createDagExecutor(
              job, factories, new MetricClientProvider.NoopMetricClientProvider())
          .executeDag();
    } finally {
      elasticsearch.stop(0);
    }
  }

  private static HttpServer server(HttpHandler handler) throws Exception {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", handler);
    server.start();
    return server;
  }
}
