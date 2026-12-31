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
package io.fleak.zephflow.lib.commands.pubsubsink;

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.pubsub.v1.stub.PublisherStub;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.PublishRequest;
import com.google.pubsub.v1.PubsubMessage;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.sink.DestinationErrors;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.tuple.Pair;

@Slf4j
public class PubSubSinkFlusher implements SimpleSinkCommand.Flusher<PubSubOutboundMessage> {

  private static final String PUBLISH_FAILED = "Pub/Sub publish failed";

  private final PublisherStub publisherStub;
  private final String topicPath;
  private final Map<String, String> additionalProperties;

  public PubSubSinkFlusher(PublisherStub publisherStub, String topicPath) {
    this(publisherStub, topicPath, null);
  }

  public PubSubSinkFlusher(
      PublisherStub publisherStub, String topicPath, Map<String, String> additionalProperties) {
    this.publisherStub = publisherStub;
    this.topicPath = topicPath;
    this.additionalProperties = additionalProperties;
  }

  @Override
  public SimpleSinkCommand.FlushResult flush(
      SimpleSinkCommand.PreparedInputEvents<PubSubOutboundMessage> preparedInputEvents,
      Map<String, String> metricTags)
      throws Exception {
    return flushInternal(preparedInputEvents, false);
  }

  @Override
  public SimpleSinkCommand.FlushResult flushBounded(
      SimpleSinkCommand.PreparedInputEvents<PubSubOutboundMessage> preparedInputEvents,
      Map<String, String> metricTags,
      io.fleak.zephflow.api.execution.ExecutionHooks hooks)
      throws Exception {
    SimpleSinkCommand.requireBoundedWriteAllowed(preparedInputEvents.preparedList().size(), hooks);
    return flushInternal(preparedInputEvents, true);
  }

  /**
   * Throws when Pub/Sub could not take the messages. Pub/Sub rejects a whole publish as {@code
   * INVALID_ARGUMENT} for one message it cannot take, such as one over the size limit or failing
   * the topic schema; the messages are then published one per call so only that message comes back
   * as an error result. A topic whose schema is gone also answers {@code INVALID_ARGUMENT}, so its
   * messages are dropped the same way. Every other status ({@code UNAVAILABLE}, {@code
   * DEADLINE_EXCEEDED}, {@code RESOURCE_EXHAUSTED}, {@code PERMISSION_DENIED}, {@code NOT_FOUND},
   * ...) and any other failure is about the topic or the connection.
   */
  @Override
  public SimpleSinkCommand.FlushResult flushNow(
      SimpleSinkCommand.PreparedInputEvents<PubSubOutboundMessage> preparedInputEvents,
      Map<String, String> metricTags)
      throws Exception {
    List<PubSubOutboundMessage> messages = preparedInputEvents.preparedList();
    if (messages.isEmpty()) {
      return new SimpleSinkCommand.FlushResult(0, 0, List.of());
    }
    PublishRequest request = publishRequest(messages);
    try {
      publisherStub.publishCallable().call(request);
      return new SimpleSinkCommand.FlushResult(messages.size(), bodyBytes(messages), List.of());
    } catch (ApiException e) {
      if (isDestinationFailure(e)) {
        throw new DestinationFailureException(publishFailed(e), e, List.of());
      }
      if (messages.size() > 1) {
        return SimpleSinkCommand.flushEachAlone(preparedInputEvents, this, metricTags);
      }
      return failedPublish(preparedInputEvents, e);
    } catch (Exception e) {
      throw new DestinationFailureException(publishFailed(e), e, List.of());
    }
  }

  private SimpleSinkCommand.FlushResult flushInternal(
      SimpleSinkCommand.PreparedInputEvents<PubSubOutboundMessage> preparedInputEvents,
      boolean bounded) {
    List<PubSubOutboundMessage> messages = preparedInputEvents.preparedList();
    if (messages.isEmpty()) {
      return new SimpleSinkCommand.FlushResult(0, 0, List.of());
    }
    PublishRequest request = publishRequest(messages);
    try {
      publisherStub.publishCallable().call(request);
      log.debug("Pub/Sub flush completed: {} messages to {}", messages.size(), topicPath);
      return new SimpleSinkCommand.FlushResult(messages.size(), bodyBytes(messages), List.of());
    } catch (Exception e) {
      if (!bounded) log.error("Pub/Sub publish failed for topic {}", topicPath, e);
      return failedPublish(preparedInputEvents, e);
    }
  }

  private PublishRequest publishRequest(List<PubSubOutboundMessage> messages) {
    List<PubsubMessage> pubsubMessages = new ArrayList<>(messages.size());
    for (PubSubOutboundMessage message : messages) {
      PubsubMessage.Builder builder =
          PubsubMessage.newBuilder().setData(ByteString.copyFromUtf8(message.body()));
      if (message.orderingKey() != null) {
        builder.setOrderingKey(message.orderingKey());
      }
      if (additionalProperties != null && !additionalProperties.isEmpty()) {
        builder.putAllAttributes(additionalProperties);
      }
      pubsubMessages.add(builder.build());
    }
    return PublishRequest.newBuilder().setTopic(topicPath).addAllMessages(pubsubMessages).build();
  }

  private static long bodyBytes(List<PubSubOutboundMessage> messages) {
    return messages.stream()
        .mapToLong(message -> message.body().getBytes(StandardCharsets.UTF_8).length)
        .sum();
  }

  private static SimpleSinkCommand.FlushResult failedPublish(
      SimpleSinkCommand.PreparedInputEvents<PubSubOutboundMessage> preparedInputEvents,
      Exception failure) {
    String message = publishFailed(failure);
    boolean destinationFailure = isDestinationFailure(failure);
    List<ErrorOutput> errorOutputs = new ArrayList<>();
    for (Pair<RecordFleakData, PubSubOutboundMessage> pair :
        preparedInputEvents.rawAndPreparedList()) {
      errorOutputs.add(new ErrorOutput(pair.getLeft(), message, destinationFailure));
    }
    return new SimpleSinkCommand.FlushResult(0, 0, errorOutputs);
  }

  private static boolean isDestinationFailure(Exception failure) {
    return !(failure instanceof ApiException answered)
        || answered.getStatusCode().getCode() != StatusCode.Code.INVALID_ARGUMENT;
  }

  /** The status code when Pub/Sub answered, never its message. */
  private static String publishFailed(Exception failure) {
    if (!(failure instanceof ApiException apiFailure)) {
      return PUBLISH_FAILED;
    }
    return DestinationErrors.describe(PUBLISH_FAILED, apiFailure.getStatusCode().getCode().name());
  }

  @Override
  public void close() {
    if (publisherStub != null) {
      publisherStub.close();
    }
  }
}
