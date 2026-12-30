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
package io.fleak.zephflow.lib.commands.s3;

import static io.fleak.zephflow.lib.TestUtils.JOB_CONTEXT;
import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.api.JobContext;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.commands.JsonConfigParser;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import io.fleak.zephflow.lib.dlq.DlqWriterFactory;
import io.fleak.zephflow.lib.serdes.encode.EncodeTestSupport;
import java.util.HashMap;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

/** A sink that fails to start closes what it already opened. */
class S3SinkCommandStartFailureTest {

  @Test
  void flusherInitializeFailure_closesTheFlusherWhichOwnsTheDlqWriter() throws Exception {
    AwsClientFactory awsClientFactory = mock(AwsClientFactory.class);
    when(awsClientFactory.credentialsSource(any()))
        .thenReturn(AwsCredentialsSource.processIdentity());
    when(awsClientFactory.s3TransferResources(any(), any(AwsCredentialsSource.class), any()))
        .thenReturn(mock(AwsClientFactory.S3TransferResources.class));
    DlqWriter dlqWriter = mock(DlqWriter.class);
    IllegalStateException initFailure = new IllegalStateException("no temp directory");
    try (MockedStatic<DlqWriterFactory> dlqFactory = mockStatic(DlqWriterFactory.class);
        MockedConstruction<BatchS3Flusher> flushers =
            mockConstruction(
                BatchS3Flusher.class,
                (flusher, context) -> doThrow(initFailure).when(flusher).initialize())) {
      dlqFactory
          .when(() -> DlqWriterFactory.createDlqWriter(any(), any(), any(), any()))
          .thenReturn(dlqWriter);

      S3SinkCommand command = command(awsClientFactory);
      RuntimeException thrown =
          assertThrows(
              RuntimeException.class,
              () -> command.initialize(new MetricClientProvider.NoopMetricClientProvider()));

      assertSame(initFailure, thrown);
      verify(flushers.constructed().getFirst()).close();
      verify(dlqWriter, never()).close();
    }
  }

  private static S3SinkCommand command(AwsClientFactory awsClientFactory) {
    JobContext jobContext =
        JobContext.builder()
            .metricTags(JOB_CONTEXT.getMetricTags())
            .otherProperties(new HashMap<>())
            .dlqConfig(JobContext.S3DlqConfig.builder().build())
            .build();
    S3SinkCommand command =
        new S3SinkCommand(
            "s3Node",
            jobContext,
            new JsonConfigParser<>(S3SinkDto.Config.class),
            new S3SinkConfigValidator(),
            awsClientFactory);
    S3SinkDto.Config config =
        S3SinkDto.Config.builder()
            .regionStr("us-east-1")
            .bucketName("bucket")
            .keyName("key")
            .batchSize(10)
            .flushIntervalMillis(1000)
            .encoding(EncodeTestSupport.format("{\"type\":\"json\",\"mode\":\"lines\"}"))
            .build();
    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));
    return command;
  }
}
