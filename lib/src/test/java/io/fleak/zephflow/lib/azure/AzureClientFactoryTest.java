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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.azure.storage.blob.BlobServiceClient;
import java.util.Base64;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class AzureClientFactoryTest {

  private static final String ACCOUNT_KEY =
      Base64.getEncoder().encodeToString("account-key-for-tests".getBytes());

  private final AzureClientFactory factory = new AzureClientFactory();

  @Test
  void buildsTheAccountEndpointFromAValidAccountName() {
    BlobServiceClient client =
        factory.createBlobServiceClientFromAccountKey("myaccount01", ACCOUNT_KEY);

    assertEquals("https://myaccount01.blob.core.windows.net", client.getAccountUrl());
  }

  @ParameterizedTest
  @ValueSource(strings = {"My-Account", "ab", "abcdefghijklmnopqrstuvwxy", "evil.com/x"})
  void refusesAnAccountNameOutsideTheRuleWithoutEchoingIt(String accountName) {
    IllegalArgumentException refusal =
        assertThrows(
            IllegalArgumentException.class,
            () -> factory.createBlobServiceClientFromAccountKey(accountName, ACCOUNT_KEY));

    assertEquals(
        "The Azure Storage account name must be 3 to 24 lowercase letters or digits.",
        refusal.getMessage());
  }

  @Test
  void buildsAClientFromAConnectionStringWithoutTheAccountNameRule() {
    String connectionString =
        "DefaultEndpointsProtocol=http;AccountName=Dev-Store;AccountKey="
            + ACCOUNT_KEY
            + ";BlobEndpoint=http://127.0.0.1:10000/Dev-Store;";

    BlobServiceClient client =
        factory.createBlobServiceClientFromConnectionString(connectionString);

    assertEquals("http://127.0.0.1:10000/Dev-Store", client.getAccountUrl());
  }
}
