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
package io.fleak.zephflow.lib.commands;

import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;

import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.commands.fssource.backend.s3.S3Lister;
import io.fleak.zephflow.lib.commands.fssource.backend.s3.S3Reader;
import io.fleak.zephflow.lib.commands.kinesis.KinesisFlusher;
import io.fleak.zephflow.lib.commands.sqssink.SqsSinkFlusher;
import io.fleak.zephflow.lib.commands.sqssource.SqsSourceFetcher;
import io.fleak.zephflow.lib.serdes.encode.RecordEncoder;
import java.util.stream.Stream;
import org.junit.jupiter.api.function.ThrowingConsumer;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.InOrder;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.transfer.s3.S3TransferManager;
import software.amazon.awssdk.utils.SdkAutoCloseable;

/** Whatever owns an AWS client closes what the client signs with, after the client. */
class AwsClientOwnerClosesCredentialsTest {

  record Owner(SdkAutoCloseable client, ThrowingConsumer<AwsCredentialsSource> buildAndClose) {}

  static Stream<Arguments> owners() {
    SqsClient sourceQueue = mock(SqsClient.class);
    SqsClient sinkQueue = mock(SqsClient.class);
    KinesisClient stream = mock(KinesisClient.class);
    S3AsyncClient uploads = mock(S3AsyncClient.class);
    S3Client listed = mock(S3Client.class);
    S3Client read = mock(S3Client.class);
    return Stream.of(
        Arguments.of(
            "SQS source fetcher",
            new Owner(
                sourceQueue,
                credentials ->
                    new SqsSourceFetcher(sourceQueue, credentials, "queue", 10, 20, 30).close())),
        Arguments.of(
            "SQS sink flusher",
            new Owner(
                sinkQueue,
                credentials -> new SqsSinkFlusher(sinkQueue, credentials, "queue").close())),
        Arguments.of(
            "Kinesis flusher",
            new Owner(
                stream,
                credentials ->
                    new KinesisFlusher(
                            stream, credentials, "stream", null, mock(RecordEncoder.class))
                        .close())),
        Arguments.of(
            "S3 transfer resources",
            new Owner(
                uploads,
                credentials ->
                    new AwsClientFactory.S3TransferResources(
                            uploads, mock(S3TransferManager.class), credentials)
                        .close())),
        Arguments.of(
            "S3 file lister",
            new Owner(listed, credentials -> new S3Lister(listed, credentials).close())),
        Arguments.of(
            "S3 file reader",
            new Owner(read, credentials -> new S3Reader(read, credentials).close())));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("owners")
  void close_closesTheClientAndThenItsCredentials(String name, Owner owner) throws Throwable {
    AwsCredentialsSource credentials = mock(AwsCredentialsSource.class);

    owner.buildAndClose().accept(credentials);

    InOrder closes = inOrder(owner.client(), credentials);
    closes.verify(owner.client()).close();
    closes.verify(credentials).close();
  }
}
