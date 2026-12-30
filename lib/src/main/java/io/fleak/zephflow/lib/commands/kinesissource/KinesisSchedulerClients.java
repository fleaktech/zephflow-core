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
package io.fleak.zephflow.lib.commands.kinesissource;

import static io.fleak.zephflow.lib.utils.MiscUtils.closeAfterFailure;

import io.fleak.zephflow.lib.aws.AwsClientFactory;
import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.cloudwatch.CloudWatchAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.kinesis.KinesisAsyncClient;
import software.amazon.awssdk.utils.SdkAutoCloseable;

/** The AWS clients one Kinesis scheduler runs on. Whoever stops the scheduler closes them. */
record KinesisSchedulerClients(
    KinesisAsyncClient kinesis, DynamoDbAsyncClient dynamo, CloudWatchAsyncClient cloudWatch)
    implements AutoCloseable {

  static KinesisSchedulerClients open(
      KinesisSourceDto.Config config, AwsCredentialsProvider credentialsProvider) {
    Region region = Region.of(config.getRegionStr());
    return open(
        () ->
            AwsClientFactory.getKinesisAsyncClient(
                region, config.getKinesisEndpoint(), credentialsProvider),
        () ->
            AwsClientFactory.getDynamoDbAsyncClient(
                region, config.getDynamoEndpoint(), credentialsProvider),
        () ->
            AwsClientFactory.getCloudWatchAsyncClient(
                region, config.getCloudWatchEndpoint(), credentialsProvider));
  }

  static KinesisSchedulerClients open(
      Supplier<KinesisAsyncClient> kinesis,
      Supplier<DynamoDbAsyncClient> dynamo,
      Supplier<CloudWatchAsyncClient> cloudWatch) {
    KinesisAsyncClient kinesisClient = kinesis.get();
    DynamoDbAsyncClient dynamoClient = null;
    try {
      dynamoClient = dynamo.get();
      return new KinesisSchedulerClients(kinesisClient, dynamoClient, cloudWatch.get());
    } catch (RuntimeException | Error failure) {
      closeAfterFailure(dynamoClient, failure);
      closeAfterFailure(kinesisClient, failure);
      throw failure;
    }
  }

  /** Builds what runs on these clients, and closes them when it cannot be built. */
  <T> T ownedBy(Function<KinesisSchedulerClients, T> owner) {
    try {
      return owner.apply(this);
    } catch (RuntimeException | Error failure) {
      closeAfterFailure(this, failure);
      throw failure;
    }
  }

  @Override
  public void close() {
    RuntimeException failure = null;
    for (SdkAutoCloseable client : List.of(cloudWatch, dynamo, kinesis)) {
      try {
        client.close();
      } catch (RuntimeException closeFailure) {
        if (failure == null) {
          failure = closeFailure;
        } else {
          failure.addSuppressed(closeFailure);
        }
      }
    }
    if (failure != null) {
      throw failure;
    }
  }
}
