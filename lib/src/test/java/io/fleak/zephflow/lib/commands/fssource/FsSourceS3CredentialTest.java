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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.commands.filedecode.Decodings;
import io.fleak.zephflow.lib.commands.fssource.api.FileLister;
import io.fleak.zephflow.lib.commands.fssource.api.FileReader;
import io.fleak.zephflow.lib.commands.fssource.api.FsBackend;
import io.fleak.zephflow.lib.commands.fssource.api.FsBackendConfig;
import io.fleak.zephflow.lib.commands.fssource.api.FsBackendRegistry;
import io.fleak.zephflow.lib.commands.fssource.backend.s3.S3BackendConfig;
import io.fleak.zephflow.lib.credentials.AwsCredential;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** What the file source hands its S3 backend to sign with. */
class FsSourceS3CredentialTest {
  private static final String ROLE_ARN = "arn:aws:iam::123456789012:role/reader";
  private static final IllegalStateException STOP_BEFORE_ANY_CLIENT =
      new IllegalStateException("stop");

  private final List<FsBackendConfig> handedToTheBackend = new ArrayList<>();

  @BeforeEach
  void registerBackend() {
    FsBackendRegistry.unregister("s3");
    FsBackendRegistry.register(
        new FsBackend() {
          @Override
          public String scheme() {
            return "s3";
          }

          @Override
          public FileLister createLister(FsBackendConfig config) {
            handedToTheBackend.add(config);
            throw STOP_BEFORE_ANY_CLIENT;
          }

          @Override
          public FileReader createReader(FsBackendConfig config) {
            handedToTheBackend.add(config);
            throw STOP_BEFORE_ANY_CLIENT;
          }

          @Override
          public Set<Capability> capabilities() {
            return Set.of();
          }
        });
  }

  @AfterEach
  void unregisterBackend() {
    FsBackendRegistry.unregister("s3");
  }

  @Test
  void roleEntry_isWhatTheBackendSignsWith() {
    Throwable startFailure =
        startFailure(
            Map.of(
                "credentialId", "aws_credential",
                "region", "us-west-2",
                "s3EndpointOverride", "http://localhost:4566"),
            Map.of("roleArn", ROLE_ARN, "externalId", "organization-external-id"));

    assertEquals(STOP_BEFORE_ANY_CLIENT, ExceptionUtils.getRootCause(startFailure));
    assertEquals(
        List.of(
            new S3BackendConfig(
                "us-west-2",
                new AwsCredential.Role(ROLE_ARN, "organization-external-id", "zephflow", false),
                "http://localhost:4566")),
        handedToTheBackend.subList(0, 1));
  }

  @Test
  void noCredential_leavesTheBackendOnTheIdentityOfTheProcess() {
    startFailure(Map.of("region", "us-west-2"), null);

    assertEquals(
        List.of(new S3BackendConfig("us-west-2", null, null)), handedToTheBackend.subList(0, 1));
  }

  @Test
  void entryThatIsNoAwsCredential_failsTheStartBeforeTheBackend() {
    Throwable startFailure =
        startFailure(Map.of("credentialId", "aws_credential"), Map.of("key", "an-api-key"));

    assertEquals(
        "the credential aws_credential is not an AWS access key, session or role",
        ExceptionUtils.getRootCause(startFailure).getMessage());
    assertEquals(List.of(), handedToTheBackend);
  }

  @Test
  void credentialRequiredAndNoneGiven_failsTheStartBeforeTheBackend() {
    Throwable startFailure = startFailure(Map.of("credentialRequired", true), null);

    assertEquals(
        "this node must sign with an AWS credential, and credentialId is blank",
        ExceptionUtils.getRootCause(startFailure).getMessage());
    assertEquals(List.of(), handedToTheBackend);
  }

  @Test
  void credentialRequiredThatIsNotABoolean_failsTheStartBeforeTheBackend() {
    Throwable startFailure = startFailure(Map.of("credentialRequired", "true"), null);

    assertEquals(
        "backendConfig.credentialRequired must be true or false",
        ExceptionUtils.getRootCause(startFailure).getMessage());
    assertEquals(List.of(), handedToTheBackend);
  }

  @Test
  void readerThatCannotBeBuilt_closesTheLister() throws Exception {
    FileLister lister = mock(FileLister.class);
    FsBackendRegistry.unregister("s3");
    FsBackendRegistry.register(
        new FsBackend() {
          @Override
          public String scheme() {
            return "s3";
          }

          @Override
          public FileLister createLister(FsBackendConfig config) {
            return lister;
          }

          @Override
          public FileReader createReader(FsBackendConfig config) {
            throw STOP_BEFORE_ANY_CLIENT;
          }

          @Override
          public Set<Capability> capabilities() {
            return Set.of();
          }
        });

    Throwable startFailure = startFailure(Map.of(), null);

    assertEquals(STOP_BEFORE_ANY_CLIENT, ExceptionUtils.getRootCause(startFailure));
    verify(lister).close();
  }

  private static Throwable startFailure(
      Map<String, Object> backendConfig, Map<String, Object> credentialEntry) {
    JobContext jobContext = TestUtils.buildJobContext(new HashMap<>());
    if (credentialEntry != null) {
      jobContext.getOtherProperties().put("aws_credential", new HashMap<>(credentialEntry));
    }
    FsSourceCommand command = new FsSourceCommand("node", jobContext);
    command.parseAndValidateArg(
        Map.of(
            "backend",
            "s3",
            "root",
            "s3://bucket/data/",
            "decoding",
            Decodings.autoCompressionConfig(Decodings.TEXT_LINE),
            "backendConfig",
            backendConfig));
    return assertThrows(
        RuntimeException.class,
        () -> command.initialize(new MetricClientProvider.NoopMetricClientProvider()));
  }
}
