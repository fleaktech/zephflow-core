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

import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.lib.commands.fssource.backend.azblob.AzureBackendConfig;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class FsSourceCommandAzureBackendConfigTest {

  private static final String ROOT = "https://fleakstorage.blob.core.windows.net/logs/firewall/";

  private static JobContext jobContext() {
    return JobContext.builder()
        .otherProperties(
            new HashMap<>(Map.of("cred1", new UsernamePasswordCredential("user", "secret"))))
        .build();
  }

  @Test
  void accountKeyCredentialNamesTheAccount() {
    AzureBackendConfig cfg =
        FsSourceCommand.azureBackendConfig(ROOT, Map.of("credentialId", "cred1"), jobContext());

    assertFalse(cfg.usesServicePrincipal());
    assertEquals("user", cfg.accountName());
    assertEquals("secret", cfg.accountKey());
  }

  @Test
  void tenantIdMakesTheCredentialAServicePrincipalOnTheRootAccount() {
    AzureBackendConfig cfg =
        FsSourceCommand.azureBackendConfig(
            ROOT, Map.of("credentialId", "cred1", "tenantId", "tenant-1"), jobContext());

    assertTrue(cfg.usesServicePrincipal());
    assertEquals("fleakstorage", cfg.accountName());
    assertEquals("tenant-1", cfg.tenantId());
    assertEquals("user", cfg.clientId());
    assertEquals("secret", cfg.clientSecret());
    assertNull(cfg.accountKey());
    assertFalse(cfg.toString().contains("secret"));
  }

  @Test
  void connectionStringWinsOverTenantId() {
    AzureBackendConfig cfg =
        FsSourceCommand.azureBackendConfig(
            ROOT,
            Map.of("connectionString", "UseDevelopmentStorage=true", "tenantId", "tenant-1"),
            jobContext());

    assertFalse(cfg.usesServicePrincipal());
    assertEquals("UseDevelopmentStorage=true", cfg.connectionString());
  }

  @Test
  void rootWithoutAnAccountHostIsRefused() {
    IllegalArgumentException failure =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                FsSourceCommand.azureBackendConfig(
                    "logs/firewall",
                    Map.of("credentialId", "cred1", "tenantId", "t"),
                    jobContext()));
    assertTrue(failure.getMessage().contains("blob.core.windows.net"));
  }
}
