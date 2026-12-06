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
package io.fleak.zephflow.lib.commands.azureeventhub;

import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Checks a checkpoint storage connection string or endpoint the way the Azure Storage SDK parses it
 * ({@code StorageConnectionString.create} and {@code BlobContainerClientBuilder.endpoint}), so a
 * malformed one is rejected before the SDK logs its parse failure, address and secrets included, at
 * ERROR. Accepts exactly what the SDK accepts.
 */
final class CheckpointStorageAddress {

  private static final String ACCOUNT_NAME = "AccountName";
  private static final String ACCOUNT_KEY = "AccountKey";
  private static final String SHARED_ACCESS_SIGNATURE = "SharedAccessSignature";
  private static final String DEFAULT_ENDPOINTS_PROTOCOL = "DefaultEndpointsProtocol";
  private static final String ENDPOINT_SUFFIX = "EndpointSuffix";
  private static final String DEFAULT_ENDPOINT_SUFFIX = "core.windows.net";
  private static final String USE_DEVELOPMENT_STORAGE = "UseDevelopmentStorage";
  private static final String DEVELOPMENT_STORAGE_PROXY_URI = "DevelopmentStorageProxyUri";
  private static final List<String> SERVICES = List.of("blob", "queue", "table", "file");
  private static final Set<String> ENDPOINT_SETTINGS =
      Set.of(
          "BlobEndpoint",
          "BlobSecondaryEndpoint",
          "QueueEndpoint",
          "QueueSecondaryEndpoint",
          "TableEndpoint",
          "TableSecondaryEndpoint",
          "FileEndpoint",
          "FileSecondaryEndpoint");
  private static final Set<String> CREDENTIAL_SETTINGS =
      Set.of(ACCOUNT_NAME, ACCOUNT_KEY, SHARED_ACCESS_SIGNATURE);
  private static final Set<String> EMULATOR_SETTINGS =
      Set.of(USE_DEVELOPMENT_STORAGE, DEVELOPMENT_STORAGE_PROXY_URI);

  private CheckpointStorageAddress() {}

  static boolean isValidConnectionString(String connectionString) {
    if (connectionString == null || connectionString.isEmpty()) {
      return false;
    }
    Optional<Map<String, String>> settings = parseSettings(connectionString);
    if (settings.isEmpty()) {
      return false;
    }
    if (settings.get().containsKey(USE_DEVELOPMENT_STORAGE)
        && EMULATOR_SETTINGS.containsAll(settings.get().keySet())) {
      return isValidEmulator(settings.get());
    }
    return isValidService(settings.get());
  }

  @SuppressWarnings("deprecation")
  static boolean isValidEndpoint(String endpoint) {
    if (endpoint == null) {
      return false;
    }
    try {
      URL url = new URL(endpoint);
      new URL("http://" + url.getAuthority());
      return true;
    } catch (MalformedURLException e) {
      return false;
    }
  }

  private static Optional<Map<String, String>> parseSettings(String connectionString) {
    Map<String, String> settings = new HashMap<>();
    for (String rawSetting : connectionString.split(";")) {
      String setting = rawSetting.trim();
      if (setting.isEmpty()) {
        continue;
      }
      int separator = setting.indexOf('=');
      // The SDK compares against the untrimmed length, so "Key= " yields an empty value.
      if (separator <= 0 || separator == rawSetting.length() - 1) {
        return Optional.empty();
      }
      settings.put(setting.substring(0, separator), setting.substring(separator + 1));
    }
    return Optional.of(settings);
  }

  private static boolean isValidEmulator(Map<String, String> settings) {
    if (!Boolean.parseBoolean(settings.get(USE_DEVELOPMENT_STORAGE))) {
      return false;
    }
    String proxyUri = settings.get(DEVELOPMENT_STORAGE_PROXY_URI);
    if (proxyUri == null) {
      return true;
    }
    Optional<URI> proxy = parseUri(proxyUri);
    if (proxy.isEmpty()) {
      return false;
    }
    String blobEndpoint =
        proxy.get().getScheme() + "://" + proxy.get().getHost() + ":10000/devstoreaccount1";
    return parseUri(blobEndpoint).isPresent() && isValidEndpoint(blobEndpoint);
  }

  private static boolean isValidService(Map<String, String> settings) {
    boolean automaticEndpoints = matchesAutomaticEndpoints(settings);
    if (!automaticEndpoints && !matchesExplicitEndpoints(settings)) {
      return false;
    }
    URI blobEndpoint = null;
    for (String service : SERVICES) {
      String primary = settings.get(endpointSetting(service, ""));
      String secondary = settings.get(endpointSetting(service, "Secondary"));
      if (primary == null && secondary != null) {
        return false;
      }
      if (primary == null && !automaticEndpoints) {
        continue;
      }
      Optional<URI> endpoint =
          primary != null
              ? explicitEndpoint(primary, secondary)
              : derivedEndpoint(settings, service);
      if (endpoint.isEmpty()) {
        return false;
      }
      if (service.equals("blob")) {
        blobEndpoint = endpoint.get();
      }
    }
    return blobEndpoint != null && isValidEndpoint(blobEndpoint.toString());
  }

  private static boolean matchesAutomaticEndpoints(Map<String, String> settings) {
    return settings.containsKey(ACCOUNT_KEY) != settings.containsKey(SHARED_ACCESS_SIGNATURE)
        && settings.containsKey(ACCOUNT_NAME)
        && settings.keySet().stream()
            .allMatch(
                key ->
                    CREDENTIAL_SETTINGS.contains(key)
                        || ENDPOINT_SETTINGS.contains(key)
                        || key.equals(DEFAULT_ENDPOINTS_PROTOCOL)
                        || key.equals(ENDPOINT_SUFFIX));
  }

  private static boolean matchesExplicitEndpoints(Map<String, String> settings) {
    boolean accountName = settings.containsKey(ACCOUNT_NAME);
    boolean accountKey = settings.containsKey(ACCOUNT_KEY);
    boolean sharedAccessSignature = settings.containsKey(SHARED_ACCESS_SIGNATURE);
    boolean validCredentials =
        (accountName && accountKey && !sharedAccessSignature)
            || (sharedAccessSignature && !accountKey)
            || (!accountName && !accountKey && !sharedAccessSignature);
    return validCredentials
        && SERVICES.stream().anyMatch(service -> settings.containsKey(endpointSetting(service, "")))
        && settings.keySet().stream()
            .allMatch(key -> CREDENTIAL_SETTINGS.contains(key) || ENDPOINT_SETTINGS.contains(key));
  }

  private static Optional<URI> explicitEndpoint(String primary, String secondary) {
    Optional<URI> primaryEndpoint = parseUri(primary);
    if (secondary != null && parseUri(secondary).isEmpty()) {
      return Optional.empty();
    }
    return primaryEndpoint;
  }

  private static Optional<URI> derivedEndpoint(Map<String, String> settings, String service) {
    String protocol = settings.getOrDefault(DEFAULT_ENDPOINTS_PROTOCOL, "https");
    String accountName = settings.get(ACCOUNT_NAME);
    if (protocol.isEmpty() || accountName.isEmpty()) {
      return Optional.empty();
    }
    String suffix = settings.getOrDefault(ENDPOINT_SUFFIX, DEFAULT_ENDPOINT_SUFFIX);
    Optional<URI> primary = parseUri(protocol + "://" + accountName + "." + service + "." + suffix);
    Optional<URI> secondary =
        parseUri(protocol + "://" + accountName + "-secondary." + service + "." + suffix);
    return secondary.isPresent() ? primary : Optional.empty();
  }

  private static String endpointSetting(String service, String role) {
    return Character.toUpperCase(service.charAt(0)) + service.substring(1) + role + "Endpoint";
  }

  private static Optional<URI> parseUri(String uri) {
    try {
      return Optional.of(new URI(uri));
    } catch (URISyntaxException e) {
      return Optional.empty();
    }
  }
}
