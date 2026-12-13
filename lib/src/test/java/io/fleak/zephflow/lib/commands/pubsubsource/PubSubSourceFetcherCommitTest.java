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
package io.fleak.zephflow.lib.commands.pubsubsource;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import com.google.api.gax.rpc.UnaryCallable;
import com.google.cloud.pubsub.v1.stub.SubscriberStub;
import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
import com.google.pubsub.v1.AcknowledgeRequest;
import com.google.pubsub.v1.ModifyAckDeadlineRequest;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.PullRequest;
import com.google.pubsub.v1.PullResponse;
import com.google.pubsub.v1.ReceivedMessage;
import io.fleak.zephflow.lib.commands.source.Fetcher;
import io.fleak.zephflow.lib.commands.source.SourceLoopHarness;
import io.fleak.zephflow.lib.dlq.DlqWriter;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PubSubSourceFetcherCommitTest {

  private static final String SUBSCRIPTION_PATH = "projects/p/subscriptions/s";

  private SubscriberStub stub;
  private UnaryCallable<PullRequest, PullResponse> pullCallable;
  private UnaryCallable<AcknowledgeRequest, Empty> ackCallable;
  private UnaryCallable<ModifyAckDeadlineRequest, Empty> modifyAckDeadlineCallable;

  @BeforeEach
  @SuppressWarnings("unchecked")
  void setUp() {
    stub = mock(SubscriberStub.class);
    pullCallable = (UnaryCallable<PullRequest, PullResponse>) mock(UnaryCallable.class);
    ackCallable = (UnaryCallable<AcknowledgeRequest, Empty>) mock(UnaryCallable.class);
    when(stub.pullCallable()).thenReturn(pullCallable);
    when(stub.acknowledgeCallable()).thenReturn(ackCallable);
    modifyAckDeadlineCallable =
        (UnaryCallable<ModifyAckDeadlineRequest, Empty>) mock(UnaryCallable.class);
    when(stub.modifyAckDeadlineCallable()).thenReturn(modifyAckDeadlineCallable);
  }

  private static ReceivedMessage rm(String ackId, String id) {
    return ReceivedMessage.newBuilder()
        .setAckId(ackId)
        .setMessage(
            PubsubMessage.newBuilder()
                .setMessageId(id)
                .setData(ByteString.copyFromUtf8("body"))
                .build())
        .build();
  }

  @Test
  void messagesAwaitingAckStayLeasedWhileTheSourceWaitsForTheSinks() throws Exception {
    AtomicLong nanos = new AtomicLong();
    List<ModifyAckDeadlineRequest> modifications = recordModifications();
    when(pullCallable.call(any(PullRequest.class)))
        .thenReturn(pulled("a1", "a2", "a3"))
        .thenReturn(PullResponse.getDefaultInstance());
    PubSubSourceFetcher fetcher =
        new PubSubSourceFetcher(stub, SUBSCRIPTION_PATH, 10, false, 30, nanos::get);
    Fetcher.PositionCommitter committer = (Fetcher.PositionCommitter) fetcher.committer();

    fetcher.fetch();
    Fetcher.Position position = committer.positionThrough(2);
    nanos.set(Duration.ofSeconds(1).toNanos());
    fetcher.fetch();
    nanos.set(Duration.ofSeconds(2).toNanos());
    fetcher.fetch();
    position.commit();
    nanos.set(Duration.ofSeconds(200).toNanos());
    fetcher.fetch();

    assertEquals(
        List.of(modification(30, "a1", "a2", "a3"), modification(125, "a1", "a2")),
        modifications,
        "extended for the 60-second pull, its margin and a minute to handle what it returns; once,"
            + " and not after the ack");
  }

  @Test
  void withoutAnExtensionConfiguredTheLeaseIsStillExtendedBeforeTheNextPull() throws Exception {
    List<ModifyAckDeadlineRequest> modifications = recordModifications();
    when(pullCallable.call(any(PullRequest.class)))
        .thenReturn(pulled("a1"))
        .thenReturn(PullResponse.getDefaultInstance());
    PubSubSourceFetcher fetcher =
        new PubSubSourceFetcher(stub, SUBSCRIPTION_PATH, 10, true, 0, () -> 0L);
    Fetcher.PositionCommitter committer = (Fetcher.PositionCommitter) fetcher.committer();

    fetcher.fetch();
    committer.positionThrough(1);
    fetcher.fetch();

    assertEquals(List.of(modification(125, "a1")), modifications);
  }

  @Test
  void aLeaseThatHasEndedIsNoLongerExtended() throws Exception {
    AtomicLong nanos = new AtomicLong();
    List<ModifyAckDeadlineRequest> modifications = new ArrayList<>();
    when(modifyAckDeadlineCallable.call(any(ModifyAckDeadlineRequest.class)))
        .thenAnswer(
            call -> {
              modifications.add(call.getArgument(0));
              throw new RuntimeException("unavailable");
            });
    when(pullCallable.call(any(PullRequest.class)))
        .thenReturn(pulled("a1"))
        .thenReturn(PullResponse.getDefaultInstance());
    PubSubSourceFetcher fetcher =
        new PubSubSourceFetcher(stub, SUBSCRIPTION_PATH, 10, true, 0, nanos::get);
    Fetcher.PositionCommitter committer = (Fetcher.PositionCommitter) fetcher.committer();

    fetcher.fetch();
    committer.positionThrough(1);
    fetcher.fetch();
    nanos.set(Duration.ofSeconds(10).toNanos());
    fetcher.fetch();

    assertEquals(List.of(modification(125, "a1")), modifications);
  }

  @Test
  void aFailedLeaseExtensionIsTriedAgainBeforeTheNextPull() throws Exception {
    List<ModifyAckDeadlineRequest> modifications = new ArrayList<>();
    when(modifyAckDeadlineCallable.call(any(ModifyAckDeadlineRequest.class)))
        .thenAnswer(
            call -> {
              modifications.add(call.getArgument(0));
              if (modifications.size() == 1) {
                throw new RuntimeException("unavailable");
              }
              return Empty.getDefaultInstance();
            });
    when(pullCallable.call(any(PullRequest.class)))
        .thenReturn(pulled("a1"))
        .thenReturn(PullResponse.getDefaultInstance());
    PubSubSourceFetcher fetcher =
        new PubSubSourceFetcher(stub, SUBSCRIPTION_PATH, 10, true, 0, () -> 0L);
    Fetcher.PositionCommitter committer = (Fetcher.PositionCommitter) fetcher.committer();

    fetcher.fetch();
    committer.positionThrough(1);
    fetcher.fetch();
    fetcher.fetch();
    fetcher.fetch();

    assertEquals(List.of(modification(125, "a1"), modification(125, "a1")), modifications);
  }

  private List<ModifyAckDeadlineRequest> recordModifications() {
    List<ModifyAckDeadlineRequest> modifications = new ArrayList<>();
    when(modifyAckDeadlineCallable.call(any(ModifyAckDeadlineRequest.class)))
        .thenAnswer(
            call -> {
              modifications.add(call.getArgument(0));
              return Empty.getDefaultInstance();
            });
    return modifications;
  }

  private static ModifyAckDeadlineRequest modification(int seconds, String... ackIds) {
    return ModifyAckDeadlineRequest.newBuilder()
        .setSubscription(SUBSCRIPTION_PATH)
        .addAllAckIds(List.of(ackIds))
        .setAckDeadlineSeconds(seconds)
        .build();
  }

  private static PullResponse pulled(String... ackIds) {
    PullResponse.Builder response = PullResponse.newBuilder();
    for (String ackId : ackIds) {
      response.addReceivedMessages(rm(ackId, ackId));
    }
    return response.build();
  }

  @Test
  void testCommitAcknowledgesPulledIds() throws Exception {
    PubSubSourceFetcher fetcher = new PubSubSourceFetcher(stub, SUBSCRIPTION_PATH, 10, false, 0);

    PullResponse response =
        PullResponse.newBuilder()
            .addReceivedMessages(rm("a-1", "m-1"))
            .addReceivedMessages(rm("a-2", "m-2"))
            .build();
    when(pullCallable.call(any(PullRequest.class))).thenReturn(response);
    when(ackCallable.call(any(AcknowledgeRequest.class))).thenReturn(Empty.getDefaultInstance());

    fetcher.fetch();
    Fetcher.Committer committer = fetcher.committer();
    committer.commit();

    verify(ackCallable)
        .call(
            argThat(
                (AcknowledgeRequest req) -> {
                  assertEquals(SUBSCRIPTION_PATH, req.getSubscription());
                  assertEquals(2, req.getAckIdsCount());
                  assertTrue(req.getAckIdsList().contains("a-1"));
                  assertTrue(req.getAckIdsList().contains("a-2"));
                  return true;
                }));
  }

  @Test
  void testCommitWithNoMessages() throws Exception {
    PubSubSourceFetcher fetcher = new PubSubSourceFetcher(stub, SUBSCRIPTION_PATH, 10, false, 0);

    when(pullCallable.call(any(PullRequest.class))).thenReturn(PullResponse.getDefaultInstance());

    fetcher.fetch();
    fetcher.committer().commit();

    verify(ackCallable, never()).call(any(AcknowledgeRequest.class));
  }

  @Test
  void testCommitChunksAtOneThousand() throws Exception {
    PubSubSourceFetcher fetcher = new PubSubSourceFetcher(stub, SUBSCRIPTION_PATH, 1500, false, 0);

    PullResponse.Builder builder = PullResponse.newBuilder();
    for (int i = 0; i < 1500; i++) {
      builder.addReceivedMessages(rm("a-" + i, "m-" + i));
    }
    when(pullCallable.call(any(PullRequest.class))).thenReturn(builder.build());
    when(ackCallable.call(any(AcknowledgeRequest.class))).thenReturn(Empty.getDefaultInstance());

    fetcher.fetch();
    fetcher.committer().commit();

    verify(ackCallable, times(2)).call(any(AcknowledgeRequest.class));
  }

  @Test
  void testCommitHandlesAckFailureGracefully() throws Exception {
    PubSubSourceFetcher fetcher = new PubSubSourceFetcher(stub, SUBSCRIPTION_PATH, 10, false, 0);

    PullResponse response = PullResponse.newBuilder().addReceivedMessages(rm("a-1", "m-1")).build();
    when(pullCallable.call(any(PullRequest.class))).thenReturn(response);
    when(ackCallable.call(any(AcknowledgeRequest.class)))
        .thenThrow(new RuntimeException("ack failed"));

    fetcher.fetch();

    assertDoesNotThrow(() -> fetcher.committer().commit());
    verify(ackCallable).call(any(AcknowledgeRequest.class));
  }

  @Test
  void commitThroughAcknowledgesOnlyHandledMessages() throws Exception {
    PubSubSourceFetcher fetcher = new PubSubSourceFetcher(stub, SUBSCRIPTION_PATH, 10, false, 0);
    List<List<String>> acked = new ArrayList<>();
    when(ackCallable.call(any(AcknowledgeRequest.class)))
        .thenAnswer(
            call -> {
              acked.add(List.copyOf(call.<AcknowledgeRequest>getArgument(0).getAckIdsList()));
              return Empty.getDefaultInstance();
            });
    when(pullCallable.call(any(PullRequest.class)))
        .thenReturn(
            PullResponse.newBuilder()
                .addReceivedMessages(rm("a-1", "m-1"))
                .addReceivedMessages(rm("a-2", "m-2"))
                .addReceivedMessages(rm("a-3", "m-3"))
                .build())
        .thenReturn(PullResponse.newBuilder().addReceivedMessages(rm("a-4", "m-4")).build());
    Fetcher.Committer committer = fetcher.committer();

    fetcher.fetch();
    committer.commitThrough(1);
    committer.commitThrough(2);
    fetcher.fetch();
    committer.commitThrough(1);

    assertEquals(List.of(List.of("a-1"), List.of("a-2"), List.of("a-3", "a-4")), acked);
  }

  @Test
  void theLoopAcksEveryHandledMessageByTheEndOfThePull() {
    List<List<String>> acked = recordAcks();
    PubSubSourceFetcher fetcher = pulling("a-1", "a-2", "a-3");

    SourceLoopHarness.run(
        fetcher,
        SourceLoopHarness.oneEventPerRecord(),
        SourceLoopHarness.failing(record -> record == 3),
        mock(DlqWriter.class));

    assertEquals(List.of("a-1", "a-2", "a-3"), acked.stream().flatMap(List::stream).toList());
  }

  private List<List<String>> recordAcks() {
    List<List<String>> acked = new ArrayList<>();
    when(ackCallable.call(any(AcknowledgeRequest.class)))
        .thenAnswer(
            call -> {
              acked.add(List.copyOf(call.<AcknowledgeRequest>getArgument(0).getAckIdsList()));
              return Empty.getDefaultInstance();
            });
    return acked;
  }

  private PubSubSourceFetcher pulling(String... ackIds) {
    PullResponse.Builder response = PullResponse.newBuilder();
    for (String ackId : ackIds) {
      response.addReceivedMessages(rm(ackId, "m-" + ackId));
    }
    when(pullCallable.call(any(PullRequest.class))).thenReturn(response.build());
    return new PubSubSourceFetcher(stub, SUBSCRIPTION_PATH, 10, false, 0);
  }
}
