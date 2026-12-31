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

import com.google.api.gax.rpc.DeadlineExceededException;
import com.google.cloud.pubsub.v1.stub.SubscriberStub;
import com.google.common.collect.Lists;
import com.google.pubsub.v1.AcknowledgeRequest;
import com.google.pubsub.v1.ModifyAckDeadlineRequest;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.PullRequest;
import com.google.pubsub.v1.PullResponse;
import com.google.pubsub.v1.ReceivedMessage;
import io.fleak.zephflow.lib.commands.source.BatchCommitStrategy;
import io.fleak.zephflow.lib.commands.source.CommitStrategy;
import io.fleak.zephflow.lib.commands.source.FetchProgress;
import io.fleak.zephflow.lib.commands.source.Fetcher;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.LongSupplier;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class PubSubSourceFetcher implements Fetcher<PubSubReceivedMessage> {

  private static final int ACK_CHUNK_SIZE = 1000;
  // Acks handled messages in one request per second at most, and at the end of each pull.
  private static final CommitStrategy COMMIT_STRATEGY = BatchCommitStrategy.ofInterval(1000);
  // The subscriber stub's default pull timeout, plus a margin
  private static final int PULL_SECONDS = 65;
  // Time left after the coming pull to handle what it returns before the next extension
  private static final int LEASE_HEADROOM_SECONDS = 60;
  // Pub/Sub's shortest ack deadline, assumed when the subscription's own is not known
  private static final int MIN_ACK_DEADLINE_SECONDS = 10;

  private final SubscriberStub subscriberStub;
  private final String subscriptionPath;
  private final int maxMessages;
  private final boolean returnImmediately;
  private final int ackDeadlineExtensionSeconds;
  private final LongSupplier nanoClock;
  private final ConcurrentLinkedQueue<Received> pendingReceived = new ConcurrentLinkedQueue<>();
  private final FetchProgress<Received> progress = new FetchProgress<>();
  // Messages whose ack waits for the sinks, by ack id, with when their lease ends
  private final Map<String, Long> leaseEndNanosAwaitingAck = new LinkedHashMap<>();

  public PubSubSourceFetcher(
      SubscriberStub subscriberStub,
      String subscriptionPath,
      int maxMessages,
      boolean returnImmediately,
      int ackDeadlineExtensionSeconds) {
    this(
        subscriberStub,
        subscriptionPath,
        maxMessages,
        returnImmediately,
        ackDeadlineExtensionSeconds,
        System::nanoTime);
  }

  PubSubSourceFetcher(
      SubscriberStub subscriberStub,
      String subscriptionPath,
      int maxMessages,
      boolean returnImmediately,
      int ackDeadlineExtensionSeconds,
      LongSupplier nanoClock) {
    this.subscriberStub = subscriberStub;
    this.subscriptionPath = subscriptionPath;
    this.maxMessages = maxMessages;
    this.returnImmediately = returnImmediately;
    this.ackDeadlineExtensionSeconds = ackDeadlineExtensionSeconds;
    this.nanoClock = nanoClock;
  }

  private record Received(String ackId, long leaseEndNanos) {}

  @Override
  public List<PubSubReceivedMessage> fetch() {
    extendLeasesOfMessagesAwaitingAck();
    PullRequest request =
        PullRequest.newBuilder()
            .setSubscription(subscriptionPath)
            .setMaxMessages(maxMessages)
            .setReturnImmediately(returnImmediately)
            .build();

    PullResponse response = pull(request);
    List<ReceivedMessage> received = response.getReceivedMessagesList();

    if (received.isEmpty()) {
      log.debug("No messages received from Pub/Sub subscription: {}", subscriptionPath);
      pendingReceived.addAll(progress.next(List.of()));
      return List.of();
    }

    List<String> ackIds = received.stream().map(ReceivedMessage::getAckId).toList();
    int leaseSeconds = MIN_ACK_DEADLINE_SECONDS;
    if (ackDeadlineExtensionSeconds > 0 && modifyAckDeadline(ackIds, ackDeadlineExtensionSeconds)) {
      leaseSeconds = ackDeadlineExtensionSeconds;
    }
    long leaseEndNanos = nanoClock.getAsLong() + Duration.ofSeconds(leaseSeconds).toNanos();

    List<PubSubReceivedMessage> result = new ArrayList<>(received.size());
    for (ReceivedMessage rm : received) {
      PubsubMessage message = rm.getMessage();
      result.add(
          new PubSubReceivedMessage(
              message.getData().toByteArray(), message.getMessageId(), rm.getAckId()));
    }
    pendingReceived.addAll(
        progress.next(ackIds.stream().map(ackId -> new Received(ackId, leaseEndNanos)).toList()));

    log.debug("Fetched {} messages from Pub/Sub subscription: {}", result.size(), subscriptionPath);
    return result;
  }

  // The server may hold a pull on an idle subscription until the client's deadline
  private PullResponse pull(PullRequest request) {
    try {
      return subscriberStub.pullCallable().call(request);
    } catch (DeadlineExceededException e) {
      return PullResponse.getDefaultInstance();
    }
  }

  @Override
  public boolean isExhausted() {
    return false;
  }

  @Override
  public Committer committer() {
    return new PositionCommitter() {
      @Override
      public void commit() {
        pendingReceived.addAll(progress.rest());
        acknowledge(takePending().stream().map(Received::ackId).toList());
      }

      @Override
      public Position positionThrough(int handledRecords) {
        pendingReceived.addAll(progress.through(handledRecords));
        List<Received> handled = takePending();
        handled.forEach(
            message -> leaseEndNanosAwaitingAck.put(message.ackId(), message.leaseEndNanos()));
        List<String> ackIds = handled.stream().map(Received::ackId).toList();
        return () -> {
          ackIds.forEach(leaseEndNanosAwaitingAck::remove);
          acknowledge(ackIds);
        };
      }
    };
  }

  /**
   * Keeps the messages whose ack waits for the sinks leased through the coming pull, so Pub/Sub
   * does not deliver them again while the sinks still hold them.
   */
  private void extendLeasesOfMessagesAwaitingAck() {
    if (leaseEndNanosAwaitingAck.isEmpty()) {
      return;
    }
    int extensionSeconds =
        Math.min(
            PubSubSourceDto.MAX_ACK_DEADLINE_EXTENSION_SECONDS,
            Math.max(ackDeadlineExtensionSeconds, PULL_SECONDS + LEASE_HEADROOM_SECONDS));
    long now = nanoClock.getAsLong();
    // An ended lease cannot be extended: Pub/Sub may already have delivered the message again
    leaseEndNanosAwaitingAck.values().removeIf(leaseEndNanos -> leaseEndNanos <= now);
    long pullEndsNanos = now + Duration.ofSeconds(PULL_SECONDS).toNanos();
    List<String> lapsing =
        leaseEndNanosAwaitingAck.entrySet().stream()
            .filter(entry -> entry.getValue() <= pullEndsNanos)
            .map(Map.Entry::getKey)
            .toList();
    long leaseEndNanos = now + Duration.ofSeconds(extensionSeconds).toNanos();
    for (List<String> chunk : Lists.partition(lapsing, ACK_CHUNK_SIZE)) {
      if (modifyAckDeadline(chunk, extensionSeconds)) {
        chunk.forEach(ackId -> leaseEndNanosAwaitingAck.put(ackId, leaseEndNanos));
      }
    }
  }

  private boolean modifyAckDeadline(List<String> ackIds, int ackDeadlineSeconds) {
    try {
      subscriberStub
          .modifyAckDeadlineCallable()
          .call(
              ModifyAckDeadlineRequest.newBuilder()
                  .setSubscription(subscriptionPath)
                  .addAllAckIds(ackIds)
                  .setAckDeadlineSeconds(ackDeadlineSeconds)
                  .build());
      return true;
    } catch (Exception e) {
      log.warn(
          "Failed to extend ack deadline for {} messages on subscription {}",
          ackIds.size(),
          subscriptionPath,
          e);
      return false;
    }
  }

  private List<Received> takePending() {
    List<Received> taken = new ArrayList<>();
    Received received;
    while ((received = pendingReceived.poll()) != null) {
      taken.add(received);
    }
    return taken;
  }

  private void acknowledge(List<String> ackIds) {
    for (List<String> chunk : Lists.partition(ackIds, ACK_CHUNK_SIZE)) {
      acknowledgeChunk(chunk);
    }
  }

  private void acknowledgeChunk(List<String> ackIds) {
    try {
      subscriberStub
          .acknowledgeCallable()
          .call(
              AcknowledgeRequest.newBuilder()
                  .setSubscription(subscriptionPath)
                  .addAllAckIds(ackIds)
                  .build());
    } catch (Exception e) {
      log.error(
          "Failed to acknowledge {} Pub/Sub messages on subscription {}",
          ackIds.size(),
          subscriptionPath,
          e);
    }
  }

  @Override
  public CommitStrategy commitStrategy() {
    return COMMIT_STRATEGY;
  }

  @Override
  public void close() throws IOException {
    if (subscriberStub != null) {
      subscriberStub.close();
    }
  }
}
