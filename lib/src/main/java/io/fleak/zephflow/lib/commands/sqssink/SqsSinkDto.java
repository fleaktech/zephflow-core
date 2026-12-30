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
package io.fleak.zephflow.lib.commands.sqssink;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.fleak.zephflow.api.CommandConfig;
import io.fleak.zephflow.lib.serdes.encode.EncodingConfig;
import lombok.*;

public interface SqsSinkDto {

  int DEFAULT_BATCH_SIZE = 10;
  int MAX_BATCH_SIZE = 10;

  @Data
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  class Config implements CommandConfig {
    @NonNull private String queueUrl;
    @NonNull private String regionStr;
    private EncodingConfig encoding;
    private String credentialId;

    /**
     * When true the node never signs with the identity of the process: it fails to start unless
     * {@code credentialId} gives an access key, a session or a role. An engine that predates this
     * field rejects it, so a node that sets it cannot run on one.
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Boolean credentialRequired;

    private String messageGroupIdExpression;
    private String deduplicationIdExpression;
    @Builder.Default private Integer batchSize = DEFAULT_BATCH_SIZE;
  }
}
