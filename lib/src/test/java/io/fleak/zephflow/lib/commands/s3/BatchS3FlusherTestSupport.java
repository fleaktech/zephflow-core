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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.structure.FleakData;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.TestUtils;
import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.MinIOContainer;
import org.testcontainers.junit.jupiter.Container;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

abstract class BatchS3FlusherTestSupport {
  static final String BUCKET_NAME = "test-batch-bucket";
  static final String KEY_NAME = "test-events";

  private S3Client testS3Client;
  BatchS3Flusher flusher;
  volatile Thread writeThread;
  private AwsClientFactory awsClientFactory;
  FleakCounter sinkOutputCounter;
  FleakCounter outputSizeCounter;
  FleakCounter sinkErrorCounter;

  @Container
  protected static MinIOContainer minioContainer =
      new MinIOContainer(TestUtils.MINIO_IMAGE).withCommand("server /data");

  @BeforeEach
  void setUp() {
    awsClientFactory = new AwsClientFactory();
    sinkOutputCounter = mock(FleakCounter.class);
    outputSizeCounter = mock(FleakCounter.class);
    sinkErrorCounter = mock(FleakCounter.class);
  }

  @AfterEach
  void tearDown() {
    try {
      if (flusher != null) flusher.close();
    } finally {
      if (testS3Client != null) {
        try {
          deleteAllObjectsInBucket();
          testS3Client.deleteBucket(b -> b.bucket(BUCKET_NAME));
        } finally {
          testS3Client.close();
        }
      }
    }
  }

  private S3Client createS3Client() {
    String endpoint = minioContainer.getS3URL();
    String accessKey = minioContainer.getUserName();
    String secretKey = minioContainer.getPassword();
    return awsClientFactory.createS3Client(
        "us-east-1", new UsernamePasswordCredential(accessKey, secretKey), endpoint);
  }

  AwsClientFactory.S3TransferResources createS3TransferResources() {
    // Mock transfer managers never reach this path.
    if (testS3Client == null) {
      S3Client client = createS3Client();
      try {
        client.createBucket(b -> b.bucket(BUCKET_NAME));
        testS3Client = client;
      } catch (RuntimeException failure) {
        client.close();
        throw failure;
      }
    }
    String endpoint = minioContainer.getS3URL();
    String accessKey = minioContainer.getUserName();
    String secretKey = minioContainer.getPassword();
    return awsClientFactory.createS3TransferResources(
        "us-east-1", new UsernamePasswordCredential(accessKey, secretKey), endpoint);
  }

  static final String TEXT_LINE = "{\"type\":\"text\",\"framing\":{\"type\":\"line\"}}";
  static final String MISSING_RAW =
      "Record validation failed: record has no string __raw__ field to write as text";

  static RecordFleakData raw(String text) {
    return (RecordFleakData) FleakData.wrap(Map.of("__raw__", text));
  }

  static List<String> asaLines(int count) {
    List<String> lines = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      lines.add("%ASA-6-302013: Built inbound TCP connection " + i + " for outside:10.0.0.1/443");
    }
    return lines;
  }

  static SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events(
      List<RecordFleakData> records) {
    SimpleSinkCommand.PreparedInputEvents<RecordFleakData> events =
        new SimpleSinkCommand.PreparedInputEvents<>();
    records.forEach(record -> events.add(record, record));
    return events;
  }

  static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        fail("condition not met within 10s");
      }
      Thread.sleep(20);
    }
  }

  byte[] readObject(String key) {
    return testS3Client.getObjectAsBytes(b -> b.bucket(BUCKET_NAME).key(key)).asByteArray();
  }

  List<String> listS3Objects() {
    ListObjectsV2Request listRequest = ListObjectsV2Request.builder().bucket(BUCKET_NAME).build();
    ListObjectsV2Response listResponse = testS3Client.listObjectsV2(listRequest);
    return listResponse.contents().stream().map(S3Object::key).collect(Collectors.toList());
  }

  private void deleteAllObjectsInBucket() {
    ListObjectsV2Request listRequest = ListObjectsV2Request.builder().bucket(BUCKET_NAME).build();
    ListObjectsV2Response listResponse;
    do {
      listResponse = testS3Client.listObjectsV2(listRequest);
      for (S3Object s3Object : listResponse.contents()) {
        testS3Client.deleteObject(b -> b.bucket(BUCKET_NAME).key(s3Object.key()));
      }
      listRequest =
          listRequest.toBuilder().continuationToken(listResponse.nextContinuationToken()).build();
    } while (listResponse.isTruncated());
  }
}
