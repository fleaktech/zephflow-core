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

import static io.fleak.zephflow.lib.commands.kinesissource.KinesisSourceCommandTest.RECORD_COUNT;
import static io.fleak.zephflow.lib.utils.JsonUtils.OBJECT_MAPPER;
import static org.junit.jupiter.api.Assertions.*;
import static org.testcontainers.containers.localstack.LocalStackContainer.Service.KINESIS;

import com.fasterxml.jackson.core.type.TypeReference;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import java.net.URI;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.kinesis.model.CreateStreamRequest;
import software.amazon.awssdk.services.kinesis.model.DescribeStreamRequest;
import software.amazon.awssdk.services.kinesis.model.PutRecordRequest;
import software.amazon.kinesis.common.InitialPositionInStream;

@Slf4j
@Testcontainers
class KinesisSourceLocalStackTest {
  private static String previousRegion;

  private static final String STREAM_NAME = "test-stream-" + UUID.randomUUID();
  private static final String APPLICATION_NAME = "test-" + UUID.randomUUID();

  private static final StaticCredentialsProvider credentialsProvider =
      StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test"));

  @Container
  public static LocalStackContainer LOCALSTACK =
      new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.5.0"))
          .withServices(
              KINESIS,
              LocalStackContainer.Service.DYNAMODB,
              LocalStackContainer.Service.CLOUDWATCH);

  private static KinesisClient kinesisClient;

  @Test
  public void testFetcher() throws Exception {

    var localStackCreds =
        new UsernamePasswordCredential(LOCALSTACK.getAccessKey(), LOCALSTACK.getSecretKey());
    var jobContext =
        TestUtils.buildJobContext(new HashMap<>(Map.of("kinesis-creds", localStackCreds)));

    var config =
        KinesisSourceDto.Config.builder()
            .decoding(KinesisSourceCommandTest.DECODING)
            .streamName(STREAM_NAME)
            .regionStr(LOCALSTACK.getRegion())
            .applicationName(APPLICATION_NAME)
            .cloudWatchEndpoint(
                new URI(
                    LOCALSTACK
                        .getEndpointOverride(LocalStackContainer.Service.CLOUDWATCH)
                        .toString()))
            .kinesisEndpoint(new URI(LOCALSTACK.getEndpointOverride(KINESIS).toString()))
            .dynamoEndpoint(
                new URI(
                    LOCALSTACK
                        .getEndpointOverride(LocalStackContainer.Service.DYNAMODB)
                        .toString()))
            .credentialId("kinesis-creds")
            .initialPosition(InitialPositionInStream.TRIM_HORIZON)
            .disableMetrics(true)
            .build();

    var commandFactory = new KinesisSourceCommandFactory();
    var command = commandFactory.createCommand("my_node", jobContext);

    var eventConsumer = new TestSourceEventAcceptor();

    command.parseAndValidateArg(OBJECT_MAPPER.convertValue(config, new TypeReference<>() {}));

    var executor = Executors.newSingleThreadExecutor();
    var worker =
        CompletableFuture.runAsync(
            () -> {
              command.initialize(new MetricClientProvider.NoopMetricClientProvider());
              command.execute("test_user", eventConsumer);
            },
            executor);
    try {
      sendTestData(RECORD_COUNT);
      CompletableFuture.anyOf(eventConsumer.delivered, worker).get(5, TimeUnit.MINUTES);
      assertFalse(worker.isDone(), "Kinesis worker stopped before shutdown was requested");
    } finally {
      command.requestStop();
      try {
        worker.get(60, TimeUnit.SECONDS);
      } finally {
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS), "Kinesis worker did not stop");
      }
    }
    KinesisSourceCommandTest.assertOutput(eventConsumer.receivedEvents);
  }

  @BeforeAll
  public static void setup() throws InterruptedException {
    previousRegion = System.getProperty("aws.region");
    System.setProperty("aws.region", LOCALSTACK.getRegion());

    kinesisClient =
        KinesisClient.builder()
            .endpointOverride(LOCALSTACK.getEndpointOverride(KINESIS))
            .region(Region.of(LOCALSTACK.getRegion()))
            .credentialsProvider(credentialsProvider)
            .build();

    var response =
        kinesisClient.createStream(
            CreateStreamRequest.builder().streamName(STREAM_NAME).shardCount(1).build());
    if (response.sdkHttpResponse().statusCode() != 200) {
      throw new RuntimeException(
          "Failed to create stream: " + response.sdkHttpResponse().statusCode());
    }

    waitForStreamToBecomeActive();
  }

  private static void waitForStreamToBecomeActive() throws InterruptedException {
    var start = System.currentTimeMillis();

    while (true) {
      var status =
          kinesisClient
              .describeStream(DescribeStreamRequest.builder().streamName(STREAM_NAME).build())
              .streamDescription()
              .streamStatusAsString();
      log.info("{}: {}", STREAM_NAME, status);
      if ("ACTIVE".equals(status)) break;
      Thread.sleep(500);
      log.info("Waiting for {} to become ACTIVE...", STREAM_NAME);
      if (System.currentTimeMillis() - start > 60000) {
        throw new RuntimeException("Stream " + STREAM_NAME + " is not available");
      }
    }
  }

  private static void sendTestData(int n) {
    for (int i = 0; i < n; i++) {
      var data = "record-" + i;
      var resp =
          kinesisClient.putRecord(
              PutRecordRequest.builder()
                  .streamName(STREAM_NAME)
                  .partitionKey(UUID.randomUUID().toString())
                  .data(SdkBytes.fromUtf8String(data))
                  .build());
      assertTrue(resp.sdkHttpResponse().isSuccessful());
    }
  }

  @AfterAll
  public static void teardown() {
    try {
      if (kinesisClient != null) kinesisClient.close();
    } finally {
      if (previousRegion == null) System.clearProperty("aws.region");
      else System.setProperty("aws.region", previousRegion);
    }
  }

  private static class TestSourceEventAcceptor implements SourceEventAcceptor {
    private final CompletableFuture<Void> delivered = new CompletableFuture<>();
    private final List<RecordFleakData> receivedEvents =
        Collections.synchronizedList(new ArrayList<>());

    @Override
    public void terminate() {}

    @Override
    public void accept(List<RecordFleakData> recordFleakData) {
      receivedEvents.addAll(recordFleakData);
      if (receivedEvents.size() >= RECORD_COUNT) delivered.complete(null);
    }
  }
}
