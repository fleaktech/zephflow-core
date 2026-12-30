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
package io.fleak.zephflow.lib.aws;

import static io.fleak.zephflow.lib.TestUtils.USERNAME_PASSWORD_CREDENTIAL;
import static io.fleak.zephflow.lib.aws.RoleTestSupport.accessDenied;
import static io.fleak.zephflow.lib.aws.RoleTestSupport.session;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import io.fleak.zephflow.lib.aws.AwsClientFactory.S3TransferResources;
import io.fleak.zephflow.lib.aws.AwsRoleException.Reason;
import io.fleak.zephflow.lib.commands.FleakErrorText;
import io.fleak.zephflow.lib.credentials.AwsCredential;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.InOrder;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;

class AwsCredentialsSourceTest {
  private static final String ROLE_ARN = "arn:aws:iam::123456789012:role/reader";
  private static final AwsCredential.Role ROLE =
      new AwsCredential.Role(ROLE_ARN, "organization-external-id", "zephflow", false);
  private static final AwsCredential.Role ENFORCED_ROLE =
      new AwsCredential.Role(ROLE_ARN, "organization-external-id", "zephflow", true);
  private static final AssumeRoleRequest WITH_EXTERNAL_ID =
      AssumeRoleRequest.builder()
          .roleArn(ROLE_ARN)
          .roleSessionName("zephflow")
          .externalId("organization-external-id")
          .build();
  private static final String NOT_ASSUMED = RoleTestSupport.notAssumedMessage(ROLE_ARN);

  private final StsClient stsClient = mock(StsClient.class);
  private final List<Region> stsRegions = new ArrayList<>();
  private final AwsClientFactory factory =
      new AwsClientFactory() {
        @Override
        protected StsClient createStsClient(Region region) {
          stsRegions.add(region);
          return stsClient;
        }
      };

  @Test
  void noCredential_leavesTheClientsOnTheDefaultChain() {
    AwsCredentialsSource source = factory.credentialsSource(null);

    assertSame(AwsCredentialsSource.processIdentity(), source);
    assertEquals(null, source.provider());
    assertEquals(List.of(), stsRegions);
  }

  @Test
  void accessKey_signsWithTheKeyAsBefore() {
    AwsCredentialsSource source =
        factory.credentialsSource(
            new AwsCredential.AccessKey(
                USERNAME_PASSWORD_CREDENTIAL.getUsername(),
                USERNAME_PASSWORD_CREDENTIAL.getPassword()));

    assertEquals(
        AwsBasicCredentials.create(
            USERNAME_PASSWORD_CREDENTIAL.getUsername(), USERNAME_PASSWORD_CREDENTIAL.getPassword()),
        source.provider().resolveCredentials());
    assertEquals(List.of(), stsRegions);
  }

  @Test
  void session_signsWithKeySecretAndTokenAndNeverCallsSts() {
    AwsCredentialsSource source =
        factory.credentialsSource(new AwsCredential.Session("ASIAEXAMPLE", "secret", "token"));

    assertEquals(
        AwsSessionCredentials.create("ASIAEXAMPLE", "secret", "token"),
        source.provider().resolveCredentials());
    assertEquals(List.of(), stsRegions);
  }

  @Test
  void role_isAssumedOnceAtCreationWithOnlyArnSessionNameAndExternalId() {
    when(stsClient.assumeRole(WITH_EXTERNAL_ID)).thenReturn(session("first", Duration.ofHours(1)));

    AwsCredentialsSource source = factory.credentialsSource(ROLE);

    verify(stsClient).assumeRole(WITH_EXTERNAL_ID);
    assertEquals(List.of(Region.US_EAST_1), stsRegions);
    assertEquals(sessionKeys("first"), keys(source.provider().resolveCredentials()));
    assertEquals(sessionKeys("first"), keys(source.provider().resolveCredentials()));
    verifyNoMoreInteractions(stsClient);
  }

  @Test
  void role_isAssumedInARegionOfItsOwnPartition() {
    when(stsClient.assumeRole(any(AssumeRoleRequest.class)))
        .thenReturn(session("first", Duration.ofHours(1)));

    factory.credentialsSource(role("arn:aws-cn:iam::123456789012:role/reader"));
    factory.credentialsSource(role("arn:aws-us-gov:iam::123456789012:role/reader"));
    IllegalArgumentException unknownPartition =
        assertThrows(
            IllegalArgumentException.class,
            () -> factory.credentialsSource(role("arn:aws-iso:iam::123456789012:role/reader")));

    assertEquals(List.of(Region.CN_NORTH_1, Region.US_GOV_WEST_1), stsRegions);
    assertEquals("roles of the partition aws-iso are not supported", unknownPartition.getMessage());
  }

  @Test
  void roleAwsRefuses_failsCreationNamingTheRoleAndClosesTheStsClient() {
    when(stsClient.assumeRole(WITH_EXTERNAL_ID)).thenThrow(accessDenied());

    AwsRoleException refused =
        assertThrows(AwsRoleException.class, () -> factory.credentialsSource(ROLE));

    assertEquals(
        List.of(Reason.NOT_ASSUMED, ROLE_ARN, NOT_ASSUMED),
        List.of(refused.getReason(), refused.getRoleArn(), refused.getMessage()));
    verify(stsClient).close();
  }

  @Test
  void enforcedRoleAwsDeniesAnotherExternalId_isAssumed() {
    when(stsClient.assumeRole(withAnotherExternalId())).thenThrow(accessDenied());
    when(stsClient.assumeRole(WITH_EXTERNAL_ID)).thenReturn(session("first", Duration.ofHours(1)));

    AwsCredentialsSource source = factory.credentialsSource(ENFORCED_ROLE);

    assertEquals(sessionKeys("first"), keys(source.provider().resolveCredentials()));
    InOrder calls = inOrder(stsClient);
    calls.verify(stsClient).assumeRole(withAnotherExternalId());
    calls.verify(stsClient).assumeRole(WITH_EXTERNAL_ID);
    verifyNoMoreInteractions(stsClient);
  }

  @Test
  void enforcedRoleWithoutAnExternalIdCondition_isRefused() {
    when(stsClient.assumeRole(any(AssumeRoleRequest.class)))
        .thenReturn(session("first", Duration.ofHours(1)));

    AwsRoleException refused =
        assertThrows(AwsRoleException.class, () -> factory.credentialsSource(ENFORCED_ROLE));

    assertEquals(
        List.of(
            Reason.OPEN_WITHOUT_EXTERNAL_ID,
            ROLE_ARN,
            "The AWS role "
                + ROLE_ARN
                + " can be assumed without its external ID. The role's trust policy must require"
                + " it in an sts:ExternalId condition."),
        List.of(refused.getReason(), refused.getRoleArn(), refused.getMessage()));
    verify(stsClient).assumeRole(withAnotherExternalId());
    verify(stsClient).close();
    verifyNoMoreInteractions(stsClient);
  }

  @Test
  void enforcedRoleAwsAllowsAnyExternalId_isRefused() {
    when(stsClient.assumeRole(any(AssumeRoleRequest.class)))
        .thenAnswer(
            call -> {
              if (call.<AssumeRoleRequest>getArgument(0).externalId() == null) {
                throw accessDenied();
              }
              return session("first", Duration.ofHours(1));
            });

    AwsRoleException refused =
        assertThrows(AwsRoleException.class, () -> factory.credentialsSource(ENFORCED_ROLE));

    assertEquals(
        List.of(Reason.OPEN_WITHOUT_EXTERNAL_ID, ROLE_ARN),
        List.of(refused.getReason(), refused.getRoleArn()));
    verify(stsClient).assumeRole(withAnotherExternalId());
    verify(stsClient).close();
    verifyNoMoreInteractions(stsClient);
  }

  @Test
  void enforcedRoleTheCheckCannotBeMade_isRefusedAsNotAssumed() {
    when(stsClient.assumeRole(withAnotherExternalId()))
        .thenThrow(SdkClientException.create("Unable to reach sts.us-east-1.amazonaws.com"));

    AwsRoleException refused =
        assertThrows(AwsRoleException.class, () -> factory.credentialsSource(ENFORCED_ROLE));

    assertEquals(
        List.of(Reason.NOT_ASSUMED, "Could not assume the AWS role " + ROLE_ARN),
        List.of(refused.getReason(), refused.getMessage()));
    verify(stsClient).close();
  }

  @Test
  void renewalAwsRefuses_failsTheRequestWithTextThatNamesTheRole() {
    when(stsClient.assumeRole(WITH_EXTERNAL_ID))
        .thenReturn(session("first", AssumedRole.BLOCK_BEFORE_EXPIRY.plusMillis(200)))
        .thenThrow(accessDenied());
    AwsCredentialsSource source = factory.credentialsSource(ROLE);

    AwsRoleException refused = awaitRefusal(source);

    assertEquals(
        List.of(
            Reason.NOT_ASSUMED,
            Optional.of(NOT_ASSUMED),
            Optional.of(NOT_ASSUMED),
            NOT_ASSUMED,
            NOT_ASSUMED),
        List.of(
            refused.getReason(),
            FleakErrorText.of(refused),
            FleakErrorText.of(new CompletionException(refused)),
            AwsErrors.describe("SQS send failed", refused),
            AwsErrors.describe("S3 upload failed", new CompletionException(refused))));
  }

  @Test
  void clientsOfARoleAwsNoLongerRenews_failTheRequestWithTextThatNamesTheRole(
      @TempDir Path directory) throws IOException {
    AwsRoleException refused = RoleTestSupport.refusedByAws(ROLE_ARN);
    AwsCredentialsSource source =
        new AwsCredentialsSource(
            () -> {
              throw refused;
            },
            List.of());
    Path file = Files.writeString(directory.resolve("upload"), "a line");
    AwsClientFactory clients = new AwsClientFactory();

    try (SqsClient sqsClient = clients.sqsClient("us-east-1", source);
        KinesisClient kinesisClient = clients.kinesisClient("us-east-1", source);
        S3Client s3Client = clients.s3Client("us-east-1", source, null);
        S3TransferResources transfer = clients.s3TransferResources("us-east-1", source, null)) {
      assertEquals(
          List.of(NOT_ASSUMED, NOT_ASSUMED, NOT_ASSUMED, NOT_ASSUMED),
          Stream.<Executable>of(
                  () -> sqsClient.receiveMessage(request -> request.queueUrl("queue")),
                  () -> kinesisClient.putRecords(request -> request.streamName("stream")),
                  () -> s3Client.headObject(request -> request.bucket("bucket").key("key")),
                  () ->
                      transfer
                          .transferManager()
                          .uploadFile(
                              upload ->
                                  upload
                                      .source(file)
                                      .putObjectRequest(put -> put.bucket("bucket").key("key")))
                          .completionFuture()
                          .join())
              .map(request -> assertThrows(RuntimeException.class, request))
              .map(failure -> AwsErrors.describe("the request failed", failure))
              .toList());
    }
  }

  @Test
  void close_closesTheStsClientOnce() {
    when(stsClient.assumeRole(WITH_EXTERNAL_ID)).thenReturn(session("first", Duration.ofHours(1)));
    AwsCredentialsSource source = factory.credentialsSource(ROLE);

    source.close();
    source.close();

    verify(stsClient, times(1)).close();
  }

  @Test
  void ownedBy_closesTheSourceWhenItsOwnerCannotBeBuilt() {
    when(stsClient.assumeRole(WITH_EXTERNAL_ID)).thenReturn(session("first", Duration.ofHours(1)));
    AwsCredentialsSource source = factory.credentialsSource(ROLE);
    IllegalStateException noOwner = new IllegalStateException("the client could not be built");

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                source.ownedBy(
                    credentials -> {
                      throw noOwner;
                    }));

    assertSame(noOwner, thrown);
    verify(stsClient).close();
  }

  private static AssumeRoleRequest withAnotherExternalId() {
    return argThat(
        request ->
            request != null
                && request.externalId() != null
                && WITH_EXTERNAL_ID.equals(
                    request.toBuilder().externalId(WITH_EXTERNAL_ID.externalId()).build())
                && !WITH_EXTERNAL_ID.equals(request));
  }

  private static AwsCredential.Role role(String roleArn) {
    return new AwsCredential.Role(roleArn, null, "zephflow", false);
  }

  private static AwsRoleException awaitRefusal(AwsCredentialsSource source) {
    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (System.nanoTime() < deadline) {
      try {
        source.provider().resolveCredentials();
        Thread.sleep(50);
      } catch (AwsRoleException refused) {
        return refused;
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        break;
      }
    }
    return fail("the session was never renewed");
  }

  private static List<String> sessionKeys(String name) {
    return List.of(name + "-key", name + "-secret", name + "-token");
  }

  private static List<String> keys(AwsCredentials credentials) {
    AwsSessionCredentials session = (AwsSessionCredentials) credentials;
    return List.of(session.accessKeyId(), session.secretAccessKey(), session.sessionToken());
  }
}
