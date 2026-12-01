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
package io.fleak.zephflow.lib.commands.fssource.backend.azblob;

import io.fleak.zephflow.lib.commands.fssource.api.FsBackendConfig;

/**
 * How the azblob backend reaches the storage account. Exactly one of: a connection string; an
 * account name + key; or an Entra ID service principal ({@code tenantId}, {@code clientId}, {@code
 * clientSecret}) on {@code accountName}.
 */
public record AzureBackendConfig(
    String connectionString,
    String accountName,
    String accountKey,
    String tenantId,
    String clientId,
    String clientSecret)
    implements FsBackendConfig {

  public AzureBackendConfig(String connectionString, String accountName, String accountKey) {
    this(connectionString, accountName, accountKey, null, null, null);
  }

  public static AzureBackendConfig servicePrincipal(
      String accountName, String tenantId, String clientId, String clientSecret) {
    return new AzureBackendConfig(null, accountName, null, tenantId, clientId, clientSecret);
  }

  public boolean usesServicePrincipal() {
    return tenantId != null && !tenantId.isBlank();
  }

  @Override
  public String toString() {
    // Never print the key, secret or connection string (it embeds the key).
    return "AzureBackendConfig[accountName="
        + accountName
        + ", tenantId="
        + tenantId
        + ", clientId="
        + clientId
        + "]";
  }
}
