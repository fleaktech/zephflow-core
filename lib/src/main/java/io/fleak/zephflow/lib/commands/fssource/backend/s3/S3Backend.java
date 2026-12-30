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
package io.fleak.zephflow.lib.commands.fssource.backend.s3;

import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.commands.fssource.api.FileLister;
import io.fleak.zephflow.lib.commands.fssource.api.FileReader;
import io.fleak.zephflow.lib.commands.fssource.api.FsBackend;
import io.fleak.zephflow.lib.commands.fssource.api.FsBackendConfig;
import java.util.Set;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;

public final class S3Backend implements FsBackend {

  public static final String SCHEME = "s3";

  @Override
  public String scheme() {
    return SCHEME;
  }

  private final AwsClientFactory awsClientFactory;

  public S3Backend() {
    this(new AwsClientFactory());
  }

  S3Backend(AwsClientFactory awsClientFactory) {
    this.awsClientFactory = awsClientFactory;
  }

  @Override
  public FileLister createLister(FsBackendConfig cfg) {
    S3BackendConfig config = (S3BackendConfig) cfg;
    return awsClientFactory
        .credentialsSource(config.credential())
        .ownedBy(credentials -> new S3Lister(client(config, credentials), credentials));
  }

  @Override
  public FileReader createReader(FsBackendConfig cfg) {
    S3BackendConfig config = (S3BackendConfig) cfg;
    return awsClientFactory
        .credentialsSource(config.credential())
        .ownedBy(credentials -> new S3Reader(client(config, credentials), credentials));
  }

  @Override
  public Set<Capability> capabilities() {
    return Set.of(Capability.DELETE, Capability.MOVE, Capability.RANGE_READ);
  }

  public static S3Client client(S3BackendConfig s3BackendConfig, AwsCredentialsSource credentials) {
    S3ClientBuilder s3ClientBuilder =
        S3Client.builder().region(Region.of(s3BackendConfig.region()));
    if (credentials.provider() != null) {
      s3ClientBuilder.credentialsProvider(credentials.provider());
    }
    if (s3BackendConfig.s3EndpointOverride() != null
        && !s3BackendConfig.s3EndpointOverride().isBlank()) {
      s3ClientBuilder.endpointOverride(
          AwsClientFactory.parseEndpointOverride(s3BackendConfig.s3EndpointOverride()));
      s3ClientBuilder.forcePathStyle(true);
    }
    return s3ClientBuilder.build();
  }
}
