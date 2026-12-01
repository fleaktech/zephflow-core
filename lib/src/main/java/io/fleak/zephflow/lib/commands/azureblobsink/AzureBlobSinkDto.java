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

import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.lib.serdes.encode.EncodingConfig;
import lombok.*;

public interface AzureBlobSinkDto {

  int DEFAULT_BATCH_SIZE = 10_000;
  long DEFAULT_FLUSH_INTERVAL_MILLIS = 10_000;
  String DEFAULT_BLOB_NAME_PREFIX = "events";

  /**
   * Where and how to write. Auth, first match wins: {@code connectionString}; {@code tenantId} +
   * {@code accountName} + {@code credentialId} (an Entra ID service principal: username = client
   * ID, password = client secret); {@code credentialId} alone (username = storage account name,
   * password = account key).
   */
  @Data
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  class Config implements CommandConfig {
    @NonNull private String containerName;

    /** Azure Storage connection string. If provided, takes priority over credentialId. */
    private String connectionString;

    /** ID of a stored UsernamePasswordCredential; see the class doc for what it holds. */
    private String credentialId;

    /** Storage account name. Required with {@code tenantId}. */
    private String accountName;

    /** Entra ID tenant. When set, {@code credentialId} is a service principal. */
    private String tenantId;

    /** Folder inside the container. Defaults to {@link #DEFAULT_BLOB_NAME_PREFIX}. */
    private String blobNamePrefix;

    /** How each batch is written: the file format (csv, json, parquet, ...) and compression. */
    private EncodingConfig encoding;

    @Builder.Default private Integer batchSize = DEFAULT_BATCH_SIZE;

    @Builder.Default private Long flushIntervalMillis = DEFAULT_FLUSH_INTERVAL_MILLIS;
  }
}
