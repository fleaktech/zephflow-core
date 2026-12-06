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

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.databricks.sdk.core.DatabricksConfig;
import com.sun.net.httpserver.HttpServer;
import io.fleak.zephflow.lib.credentials.DatabricksCredential;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class DatabricksClientFactoryTest {

  private HttpServer workspace;
  private String host;

  @BeforeEach
  void startWorkspace() throws IOException {
    workspace = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    host = "http://localhost:" + workspace.getAddress().getPort();
    byte[] oidcEndpoints =
        """
        {"authorization_endpoint": "%1$s/oidc/v1/authorize", "token_endpoint": "%1$s/oidc/v1/token"}
        """
            .formatted(host)
            .getBytes(StandardCharsets.UTF_8);
    workspace.createContext(
        "/",
        exchange -> {
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, oidcEndpoints.length);
          try (OutputStream body = exchange.getResponseBody()) {
            body.write(oidcEndpoints);
          }
        });
    workspace.start();
  }

  @AfterEach
  void stopWorkspace() {
    workspace.stop(0);
  }

  @Test
  void createsClientInProcessWithoutPathVariable() throws Exception {
    assertEquals(new ProcessResult(0, List.of(host, ""), ""), createClientInChild(Map.of()));
  }

  @Test
  void resolvesPathFromProcessEnvironmentWhenSet() throws Exception {
    String path = String.join(File.pathSeparator, "/opt/first", "/opt/second");

    assertEquals(
        new ProcessResult(0, List.of(host, "/opt/first,/opt/second"), ""),
        createClientInChild(Map.of("PATH", path)));
  }

  /** Creates a client in a child JVM whose environment holds only the given variables. */
  private ProcessResult createClientInChild(Map<String, String> environment) throws Exception {
    Path output = Files.createTempFile("databricks-client", ".out");
    Path errors = Files.createTempFile("databricks-client", ".err");
    ProcessBuilder processBuilder =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                CreateClient.class.getName(),
                host)
            .redirectInput(ProcessBuilder.Redirect.from(new File("/dev/null")))
            .redirectOutput(output.toFile())
            .redirectError(errors.toFile());
    processBuilder.environment().clear();
    processBuilder.environment().putAll(environment);

    Process process = processBuilder.start();
    try {
      if (!process.waitFor(1, TimeUnit.MINUTES)) {
        throw new AssertionError("the child JVM did not exit within a minute");
      }
      List<String> outputLines = Files.readAllLines(output);
      return new ProcessResult(
          process.exitValue(),
          outputLines.subList(Math.max(0, outputLines.size() - 2), outputLines.size()),
          Files.readString(errors));
    } finally {
      process.destroyForcibly();
      Files.deleteIfExists(output);
      Files.deleteIfExists(errors);
    }
  }

  private static DatabricksCredential credential(String host) {
    return DatabricksCredential.builder()
        .host(host)
        .clientId("client-id")
        .clientSecret("client-secret")
        .build();
  }

  private record ProcessResult(int exitCode, List<String> lastOutputLines, String errorOutput) {}

  static class CreateClient {
    public static void main(String[] arguments) {
      DatabricksConfig config =
          DatabricksClientFactory.createClient(credential(arguments[0])).config();
      System.out.println(config.getHost());
      System.out.println(String.join(",", config.getEnv().getPath()));
    }
  }
}
