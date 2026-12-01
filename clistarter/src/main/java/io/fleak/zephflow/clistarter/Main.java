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
package io.fleak.zephflow.clistarter;

import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.InfluxDBClientFactory;
import com.influxdb.client.InfluxDBClientOptions;
import io.fleak.zephflow.api.metric.InfluxDBMetricClientProvider;
import io.fleak.zephflow.api.metric.InfluxDBMetricSender;
import io.fleak.zephflow.api.metric.InfluxDBV2MetricClientProvider;
import io.fleak.zephflow.api.metric.InfluxDBV2MetricSender;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.metric.SplunkMetricClientProvider;
import io.fleak.zephflow.api.metric.SplunkMetricSender;
import io.fleak.zephflow.lib.utils.JsonUtils;
import io.fleak.zephflow.runner.DagExecutor;
import io.fleak.zephflow.runner.JobConfig;
import io.fleak.zephflow.runner.RunSummary;
import io.fleak.zephflow.runner.RunSummaryMetricClientProvider;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.cli.ParseException;
import org.influxdb.InfluxDB;
import org.influxdb.InfluxDBFactory;
import org.influxdb.dto.Query;

/** Created by bolei on 9/26/24 */
@Slf4j
public class Main {

  public static final String RUN_SUMMARY_FILE_ENV_VAR = "ZEPHFLOW_RUN_SUMMARY_FILE";

  public static final String RUN_SUMMARY_FILE_SYS_PROP = "zephflow.run.summary.file";

  public static final String STATS_FILE_ENV_VAR = "ZEPHFLOW_STATS_FILE";

  public static final String STATS_FILE_SYS_PROP = "zephflow.stats.file";

  public static final String CONTROL_FILE_ENV_VAR = "ZEPHFLOW_CONTROL_FILE";

  public static final String CONTROL_FILE_SYS_PROP = "zephflow.control.file";

  public static void main(String[] args) throws Exception {
    try {
      JobConfig jobConfig = JobCliParser.parseArgs(args);
      try (MetricClientProvider innerProvider = createMetricClientProvider(args)) {
        RunSummaryMetricClientProvider metricClientProvider =
            new RunSummaryMetricClientProvider(innerProvider);
        boolean drained = false;
        try {
          DagExecutor dagExecutor = DagExecutor.createDagExecutor(jobConfig, metricClientProvider);
          drained =
              dagExecutor.executeDagWithRunFiles(
                  resolveOptionalPath(STATS_FILE_ENV_VAR, STATS_FILE_SYS_PROP),
                  resolveOptionalPath(CONTROL_FILE_ENV_VAR, CONTROL_FILE_SYS_PROP));
        } catch (Exception e) {
          // Without this the failure only reaches stderr, which the run logs don't carry.
          log.error("Pipeline run failed: {}", e.getMessage(), e);
          throw e;
        } finally {
          writeRunSummary(metricClientProvider.summarize(), drained, resolveRunSummaryPath());
        }
      }
    } catch (ParseException cliParseException) {
      JobCliParser.printUsage("pipelinejob");
      System.exit(1);
    }
  }

  private static String resolveRunSummaryPath() {
    return resolvePath(RUN_SUMMARY_FILE_ENV_VAR, RUN_SUMMARY_FILE_SYS_PROP);
  }

  private static Path resolveOptionalPath(String envVar, String sysProp) {
    String path = resolvePath(envVar, sysProp);
    return path == null || path.isBlank() ? null : Path.of(path);
  }

  private static String resolvePath(String envVar, String sysProp) {
    String path = System.getenv(envVar);
    if (path == null || path.isBlank()) {
      path = System.getProperty(sysProp);
    }
    return path;
  }

  /** {@code drained} is written only when true, so readers that predate it see no new field. */
  static void writeRunSummary(RunSummary runSummary, boolean drained, String path) {
    if (path == null || path.isBlank()) {
      return;
    }
    try {
      Map<String, Object> payload = new LinkedHashMap<>();
      payload.put("counters", new TreeMap<>(runSummary.counters()));
      payload.put("summary", runSummary.summaryText());
      payload.put("sinks", runSummary.sinks());
      if (drained) {
        payload.put("drained", true);
      }
      if (runSummary.processingErrorSample() != null) {
        payload.put("processingErrorSample", runSummary.processingErrorSample());
      }
      Files.writeString(Path.of(path), JsonUtils.toJsonString(payload));
      log.info("Wrote run summary to {}: {}", path, runSummary.summaryText());
    } catch (Exception e) {
      log.error("Failed to write run summary to {}", path, e);
    }
  }

  private static MetricClientProvider createMetricClientProvider(String[] args) {
    try {
      JobCliParser.MetricClientType metricClientType = JobCliParser.getMetricClientType(args);
      log.info("Selected metric client:  {}", metricClientType.getValue());

      return switch (metricClientType) {
        case INFLUXDB -> createInfluxDBMetricClientProvider(args);
        case INFLUXDB_V2 -> createInfluxDBV2MetricClientProvider(args);
        case SPLUNK -> createSplunkMetricClientProvider(args);
        case NOOP -> new MetricClientProvider.NoopMetricClientProvider();
      };
    } catch (Exception e) {
      log.error("Failed to create metric client provider: {}", e.getMessage());
      return new MetricClientProvider.NoopMetricClientProvider();
    }
  }

  private static MetricClientProvider createInfluxDBMetricClientProvider(String[] args)
      throws ParseException {
    try {
      InfluxDBMetricSender.InfluxDBConfig influxDBConfig = JobCliParser.parseInfluxDBConfig(args);
      log.info("influxDB config:{}", influxDBConfig);

      // Create InfluxDB client with optional authentication
      InfluxDB influxDB = createInfluxDBClient(influxDBConfig);

      // Set database and create if it doesn't exist
      setupDatabase(influxDB, influxDBConfig);

      InfluxDBMetricSender influxDBMetricSender =
          new InfluxDBMetricSender(influxDBConfig, influxDB);
      return new InfluxDBMetricClientProvider(influxDBMetricSender);
    } catch (Exception e) {
      log.error("Failed to initialize InfluxDB: {}", e.getMessage());
      throw e;
    }
  }

  private static InfluxDB createInfluxDBClient(InfluxDBMetricSender.InfluxDBConfig config) {
    log.debug("Creating InfluxDB client for URL: {}", config.getUrl());

    InfluxDB client;
    if (hasCredentials(config)) {
      log.debug("Using username/password authentication");
      client = InfluxDBFactory.connect(config.getUrl(), config.getUsername(), config.getPassword());
    } else {
      log.debug("Using connection without authentication");
      client = InfluxDBFactory.connect(config.getUrl());
    }

    // Configure client for better performance
    client.setLogLevel(InfluxDB.LogLevel.NONE);
    client.enableBatch(100, 200, java.util.concurrent.TimeUnit.MILLISECONDS);

    return client;
  }

  private static boolean hasCredentials(InfluxDBMetricSender.InfluxDBConfig config) {
    return config.getUsername() != null
        && !config.getUsername().trim().isEmpty()
        && config.getPassword() != null
        && !config.getPassword().trim().isEmpty();
  }

  private static void setupDatabase(InfluxDB influxDB, InfluxDBMetricSender.InfluxDBConfig config) {
    if (config.getDatabase() != null && !config.getDatabase().trim().isEmpty()) {
      String databaseName = config.getDatabase().trim();
      log.info("Setting up InfluxDB database: {}", databaseName);

      try {
        log.debug("Creating database '{}' if it doesn't exist", databaseName);
        influxDB.query(new Query("CREATE DATABASE \"" + databaseName + "\""));
        log.info("Successfully created/verified database: {}", databaseName);

        log.debug("Setting active database to: {}", databaseName);
        influxDB.setDatabase(databaseName);
        log.info("Successfully set active database to: {}", databaseName);

      } catch (Exception e) {
        log.error("Failed to setup InfluxDB database '{}': {}", databaseName, e.getMessage(), e);
        throw e;
      }
    } else {
      log.warn("InfluxDB database name is null or empty, skipping database setup");
    }
  }

  private static MetricClientProvider createSplunkMetricClientProvider(String[] args)
      throws ParseException {
    try {
      SplunkMetricSender.SplunkConfig splunkConfig = JobCliParser.parseSplunkConfig(args);
      log.info("Splunk config: {}", splunkConfig);

      SplunkMetricSender splunkMetricSender = new SplunkMetricSender(splunkConfig);
      return new SplunkMetricClientProvider(splunkMetricSender);
    } catch (Exception e) {
      log.error("Failed to initialize Splunk: {}", e.getMessage());
      throw e;
    }
  }

  private static MetricClientProvider createInfluxDBV2MetricClientProvider(String[] args)
      throws ParseException {
    try {
      InfluxDBV2MetricSender.InfluxDBV2Config influxDBV2Config =
          JobCliParser.parseInfluxDBV2Config(args);
      log.info("InfluxDB 2.x config: {}", influxDBV2Config);

      // Create InfluxDB 2.x client
      InfluxDBClient influxDBV2Client = createInfluxDBV2Client(influxDBV2Config);

      InfluxDBV2MetricSender influxDBV2MetricSender =
          new InfluxDBV2MetricSender(influxDBV2Config, influxDBV2Client);
      return new InfluxDBV2MetricClientProvider(influxDBV2MetricSender);
    } catch (Exception e) {
      log.error("Failed to initialize InfluxDB 2.x: {}", e.getMessage());
      throw e;
    }
  }

  private static InfluxDBClient createInfluxDBV2Client(
      InfluxDBV2MetricSender.InfluxDBV2Config config) {
    log.debug("Creating InfluxDB 2.x client for URL: {}", config.getUrl());

    if (config.getToken() == null || config.getToken().trim().isEmpty()) {
      throw new IllegalArgumentException("InfluxDB 2.x requires a token for authentication");
    }

    InfluxDBClientOptions options =
        InfluxDBClientOptions.builder()
            .url(config.getUrl())
            .authenticateToken(config.getToken().toCharArray())
            .org(config.getOrg())
            .bucket(config.getBucket())
            .build();

    InfluxDBClient client = InfluxDBClientFactory.create(options);

    log.info("InfluxDB 2.x client created successfully");
    return client;
  }
}
