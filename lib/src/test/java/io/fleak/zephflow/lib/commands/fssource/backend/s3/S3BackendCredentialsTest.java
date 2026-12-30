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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.aws.RoleTestSupport;
import io.fleak.zephflow.lib.commands.fssource.api.FileLister;
import io.fleak.zephflow.lib.commands.fssource.api.FileReader;
import io.fleak.zephflow.lib.credentials.AwsCredential;
import java.util.List;
import org.junit.jupiter.api.Test;

class S3BackendCredentialsTest {
  private static final AwsCredential ROLE =
      new AwsCredential.Role("arn:aws:iam::123456789012:role/reader", null, "zephflow", false);

  private final AwsClientFactory factory = mock(AwsClientFactory.class);
  private final S3Backend backend = new S3Backend(factory);

  @Test
  void listerAndReader_eachSignWithTheirOwnSourceOfTheConfiguredCredentialAndCloseIt()
      throws Exception {
    AwsCredentialsSource forLister = RoleTestSupport.credentialsSourceMock();
    AwsCredentialsSource forReader = RoleTestSupport.credentialsSourceMock();
    when(factory.credentialsSource(ROLE)).thenReturn(forLister, forReader);
    S3BackendConfig config = new S3BackendConfig("us-east-1", ROLE, null);

    FileLister lister = backend.createLister(config);
    FileReader reader = backend.createReader(config);
    verify(forLister, never()).close();
    verify(forReader, never()).close();
    lister.close();
    reader.close();

    verify(forLister).close();
    verify(forReader).close();
  }

  @Test
  void clientThatCannotBeBuilt_closesTheSource() {
    AwsCredentialsSource source = mock(AwsCredentialsSource.class);
    when(source.ownedBy(any())).thenCallRealMethod();
    when(factory.credentialsSource(ROLE)).thenReturn(source);
    S3BackendConfig config = new S3BackendConfig("us-east-1", ROLE, "https://bad host:9000");

    List<String> failures =
        List.of(
            assertThrows(IllegalArgumentException.class, () -> backend.createLister(config))
                .getMessage(),
            assertThrows(IllegalArgumentException.class, () -> backend.createReader(config))
                .getMessage());

    assertEquals(
        List.of("s3EndpointOverride is not a valid URI", "s3EndpointOverride is not a valid URI"),
        failures);
    verify(source, times(2)).close();
  }
}
