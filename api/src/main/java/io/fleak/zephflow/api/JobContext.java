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
package io.fleak.zephflow.api;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import io.fleak.zephflow.api.execution.ExecutionHooks;
import java.io.Serializable;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/** Created by bolei on 5/11/24 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class JobContext implements Serializable {
  public static final String FLAG_TEST_MODE = "TEST_MODE";
  public static final String FLAG_BOUNDED_MODE = "BOUNDED_MODE";
  public static final String DATA_KEY_PREFIX = "DATA_KEY_PREFIX";
  public static final String FLAG_SKIP_RAW_DATA_SAMPLING = "SKIP_RAW_DATA_SAMPLING";
  public static final String CHECKPOINT_URL = "CHECKPOINT_URL";
  public static final String CHECKPOINT_SCOPE = "CHECKPOINT_SCOPE";
  public static final String REPLICA_INDEX = "REPLICA_INDEX";
  public static final String REPLICA_COUNT = "REPLICA_COUNT";
  public static final String STORE_FORWARD_DIR = "STORE_FORWARD_DIR";
  public static final String SINK_SPILL_AFTER_MS = "SINK_SPILL_AFTER_MS";

  /**
   * Ids of the nodes whose checks against a remote system are left to the worker that runs them.
   * The control plane sets it when it compiles a DAG it cannot reach that system from, such as a
   * sink whose connection runs through a customer cluster's private network.
   */
  public static final String REMOTE_CHECKS_ON_THE_WORKER = "REMOTE_CHECKS_ON_THE_WORKER";

  private @Builder.Default Map<String, Serializable> otherProperties = new HashMap<>();
  private @Builder.Default Map<String, String> metricTags = new HashMap<>();

  private String logLevel;
  private DlqConfig dlqConfig;

  @JsonIgnore @lombok.ToString.Exclude @lombok.EqualsAndHashCode.Exclude
  private transient ExecutionHooks executionHooks;

  public JobContext(
      Map<String, Serializable> otherProperties,
      Map<String, String> metricTags,
      String logLevel,
      DlqConfig dlqConfig) {
    this(otherProperties, metricTags, logLevel, dlqConfig, null);
  }

  /** Makes a per-operator runtime context without changing the shared compiled job context. */
  public JobContext withExecutionHooks(ExecutionHooks hooks) {
    return new JobContext(otherProperties, metricTags, logLevel, dlqConfig, hooks);
  }

  /** True during bounded validation as well as per-operator execution. */
  @JsonIgnore
  public boolean isBoundedExecution() {
    return executionHooks != null
        || (otherProperties != null && Boolean.TRUE.equals(otherProperties.get(FLAG_BOUNDED_MODE)));
  }

  public boolean checksRemotelyOnTheWorker(String nodeId) {
    return otherProperties != null
        && otherProperties.get(REMOTE_CHECKS_ON_THE_WORKER) instanceof Collection<?> nodeIds
        && nodeIds.contains(nodeId);
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
  @JsonSubTypes({
    @JsonSubTypes.Type(value = S3DlqConfig.class, name = "s3"),
    @JsonSubTypes.Type(value = GcsDlqConfig.class, name = "gcs"),
  })
  public interface DlqConfig {}

  @Data
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class S3DlqConfig implements DlqConfig {
    private String region;
    private String bucket;
    private int batchSize;
    private int flushIntervalMillis;
    private String accessKeyId;
    private String secretAccessKey;
    private String s3EndpointOverride;

    /**
     * PEM certificates of authorities the writer's S3 client trusts besides the JVM's default ones,
     * for a store whose certificate a private authority issued. Absent for the default trust only.
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String caCertificates;

    private @Builder.Default long rawDataSampleIntervalMs = 60_000;
  }

  @Data
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class GcsDlqConfig implements DlqConfig {
    private String bucket;
    private String serviceAccountJson;
    private int batchSize;
    private int flushIntervalMillis;
    private @Builder.Default long rawDataSampleIntervalMs = 60_000;
  }
}
