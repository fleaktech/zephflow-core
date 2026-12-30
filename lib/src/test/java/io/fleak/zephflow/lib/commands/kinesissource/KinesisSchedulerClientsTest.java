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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import software.amazon.awssdk.services.cloudwatch.CloudWatchAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.kinesis.KinesisAsyncClient;

class KinesisSchedulerClientsTest {
  private final KinesisAsyncClient kinesis = mock(KinesisAsyncClient.class);
  private final DynamoDbAsyncClient dynamo = mock(DynamoDbAsyncClient.class);
  private final CloudWatchAsyncClient cloudWatch = mock(CloudWatchAsyncClient.class);
  private final IllegalStateException failure = new IllegalStateException("not built");

  @Test
  void open_closesTheKinesisClientWhenTheDynamoClientCannotBeBuilt() {
    assertSame(
        failure,
        assertThrows(
            IllegalStateException.class,
            () ->
                KinesisSchedulerClients.open(
                    () -> kinesis,
                    () -> {
                      throw failure;
                    },
                    () -> cloudWatch)));

    verify(kinesis).close();
    verifyNoInteractions(cloudWatch);
  }

  @Test
  void open_closesBothClientsBuiltWhenTheCloudWatchClientCannotBe() {
    assertSame(
        failure,
        assertThrows(
            IllegalStateException.class,
            () ->
                KinesisSchedulerClients.open(
                    () -> kinesis,
                    () -> dynamo,
                    () -> {
                      throw failure;
                    })));

    verify(dynamo).close();
    verify(kinesis).close();
  }

  @Test
  void ownedBy_closesTheClientsWhenTheirOwnerCannotBeBuilt() {
    KinesisSchedulerClients clients = new KinesisSchedulerClients(kinesis, dynamo, cloudWatch);

    assertSame(
        failure,
        assertThrows(
            IllegalStateException.class,
            () ->
                clients.ownedBy(
                    opened -> {
                      throw failure;
                    })));

    verify(cloudWatch).close();
    verify(dynamo).close();
    verify(kinesis).close();
  }

  @Test
  void close_closesEveryClientAndThrowsWhatFailed() {
    IllegalStateException cloudWatchNotClosed = new IllegalStateException("cloudwatch");
    IllegalStateException dynamoNotClosed = new IllegalStateException("dynamo");
    doThrow(cloudWatchNotClosed).when(cloudWatch).close();
    doThrow(dynamoNotClosed).when(dynamo).close();
    KinesisSchedulerClients clients = new KinesisSchedulerClients(kinesis, dynamo, cloudWatch);

    IllegalStateException closeFailure = assertThrows(IllegalStateException.class, clients::close);

    assertSame(cloudWatchNotClosed, closeFailure);
    assertArrayEquals(new Throwable[] {dynamoNotClosed}, closeFailure.getSuppressed());
    InOrder closes = inOrder(cloudWatch, dynamo, kinesis);
    closes.verify(cloudWatch).close();
    closes.verify(dynamo).close();
    closes.verify(kinesis).close();
  }
}
