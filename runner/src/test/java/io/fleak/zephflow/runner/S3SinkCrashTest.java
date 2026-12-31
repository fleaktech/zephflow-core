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
package io.fleak.zephflow.runner;

import io.fleak.zephflow.lib.aws.AwsClientFactory;
import io.fleak.zephflow.lib.credentials.UsernamePasswordCredential;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MinIOContainer;
import org.testcontainers.lifecycle.Startable;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Object;

class S3SinkCrashTest extends SinkCrashTestSupport {

  private static final String BUCKET = "crash";
  private static final String REGION = "us-east-1";

  private final MinIOContainer store =
      new MinIOContainer(
              DockerImageName.parse("pgsty/minio:RELEASE.2026-08-04T00-00-00Z")
                  .asCompatibleSubstituteFor("minio/minio"))
          .withCommand("server /data");
  private S3Client s3;

  @Override
  List<Startable> containers() {
    return List.of(source, store);
  }

  @BeforeEach
  void createClient() {
    s3 =
        new AwsClientFactory()
            .createS3Client(
                REGION,
                new UsernamePasswordCredential(store.getUserName(), store.getPassword()),
                store.getS3URL());
  }

  @AfterEach
  void stopStore() {
    s3.close();
    store.stop();
  }

  /** The store refuses every upload until its bucket exists. */
  @Test
  void recordsHeldByAKilledWorkerAreDeliveredAfterARestart() throws Exception {
    produce(0, RECORDS);
    Process worker = startWorker();
    awaitRetryPastTheLimit(worker);
    crashWithRecordsHeld(worker, 0, 0, () -> s3.createBucket(b -> b.bucket(BUCKET)));
    awaitEveryRecordDelivered(startWorker());
  }

  private Process startWorker() throws Exception {
    return startWorker(
        "s3sink",
        Map.of(
            "regionStr",
            REGION,
            "bucketName",
            BUCKET,
            "keyName",
            "events",
            "credentialId",
            CREDENTIAL,
            "s3EndpointOverride",
            store.getS3URL(),
            "encoding",
            Map.of("format", Map.of("type", "json", "mode", "lines"))),
        Map.of("username", store.getUserName(), "password", store.getPassword()));
  }

  @Override
  List<String> delivered() {
    List<String> ids = new ArrayList<>();
    for (S3Object object : s3.listObjectsV2(b -> b.bucket(BUCKET)).contents()) {
      ids.addAll(
          FakeDestination.idsIn(
              s3.getObjectAsBytes(b -> b.bucket(BUCKET).key(object.key())).asUtf8String()));
    }
    return ids;
  }
}
