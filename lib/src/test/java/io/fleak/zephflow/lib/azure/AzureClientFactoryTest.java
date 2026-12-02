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
package io.fleak.zephflow.lib.azure;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.Test;

/** Each auth method builds a client for the account's blob endpoint without calling Azure. */
class AzureClientFactoryTest {

  private static final String KEY =
      "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA==";
  private final AzureClientFactory factory = new AzureClientFactory();

  @Test
  void everyAuthMethodTargetsTheAccountsBlobEndpoint() {
    assertEquals(
        List.of(
            "https://acct.blob.core.windows.net",
            "https://acct.blob.core.windows.net",
            "https://acct.blob.core.windows.net"),
        List.of(
            factory.createBlobServiceClientFromAccountKey("acct", KEY).getAccountUrl(),
            factory
                .createBlobServiceClientFromClientSecret("acct", "tenant", "client", "secret")
                .getAccountUrl(),
            factory
                .createBlobServiceClientFromConnectionString(
                    "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey="
                        + KEY
                        + ";EndpointSuffix=core.windows.net")
                .getAccountUrl()));
  }
}
