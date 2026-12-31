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
package io.fleak.zephflow.lib.commands.gcssink;

import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.lib.commands.sink.DestinationErrors;
import io.fleak.zephflow.lib.commands.sink.DestinationFailureException;
import io.fleak.zephflow.lib.commands.sink.SimpleSinkCommand;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class GcsSinkFlusher implements SimpleSinkCommand.Flusher<GcsOutboundMessage> {

  private static final DateTimeFormatter OBJECT_NAME_FORMATTER =
      DateTimeFormatter.ofPattern("yyyy/MM/dd/HH-mm-ss");
  private static final String UPLOAD_FAILED = "GCS upload failed";

  private final Storage storage;
  private final String bucketName;
  private final String objectPrefix;

  public GcsSinkFlusher(Storage storage, String bucketName, String objectPrefix) {
    this.storage = storage;
    this.bucketName = bucketName;
    this.objectPrefix = objectPrefix;
  }

  @Override
  public SimpleSinkCommand.FlushResult flush(
      SimpleSinkCommand.PreparedInputEvents<GcsOutboundMessage> preparedInputEvents,
      Map<String, String> metricTags)
      throws Exception {
    return flushInternal(preparedInputEvents, false);
  }

  @Override
  public SimpleSinkCommand.FlushResult flushBounded(
      SimpleSinkCommand.PreparedInputEvents<GcsOutboundMessage> preparedInputEvents,
      Map<String, String> metricTags,
      io.fleak.zephflow.api.execution.ExecutionHooks hooks)
      throws Exception {
    SimpleSinkCommand.requireBoundedWriteAllowed(preparedInputEvents.preparedList().size(), hooks);
    return flushInternal(preparedInputEvents, true);
  }

  /**
   * Throws for every failed upload: the object holds the records as opaque lines, so a failure is
   * about the bucket, its permissions or the connection, never about a record.
   */
  @Override
  public SimpleSinkCommand.FlushResult flushNow(
      SimpleSinkCommand.PreparedInputEvents<GcsOutboundMessage> preparedInputEvents,
      Map<String, String> metricTags) {
    List<GcsOutboundMessage> messages = preparedInputEvents.preparedList();
    if (messages.isEmpty()) {
      return new SimpleSinkCommand.FlushResult(0, 0, List.of());
    }
    byte[] bytes = combine(messages);
    try {
      upload(bytes);
    } catch (Exception e) {
      throw new DestinationFailureException(uploadFailed(e), e, List.of());
    }
    return new SimpleSinkCommand.FlushResult(messages.size(), bytes.length, List.of());
  }

  private SimpleSinkCommand.FlushResult flushInternal(
      SimpleSinkCommand.PreparedInputEvents<GcsOutboundMessage> preparedInputEvents,
      boolean bounded) {
    List<GcsOutboundMessage> messages = preparedInputEvents.preparedList();
    if (messages.isEmpty()) {
      return new SimpleSinkCommand.FlushResult(0, 0, List.of());
    }

    byte[] bytes = combine(messages);
    try {
      String objectName = upload(bytes);
      log.debug("Uploaded {} events to GCS as: {}", messages.size(), objectName);
      return new SimpleSinkCommand.FlushResult(messages.size(), bytes.length, List.of());
    } catch (Exception e) {
      if (!bounded) log.error("Failed to upload to GCS bucket {}", bucketName, e);
      List<ErrorOutput> errors =
          preparedInputEvents.rawAndPreparedList().stream()
              .map(p -> ErrorOutput.undelivered(p.getLeft(), uploadFailed(e)))
              .collect(Collectors.toList());
      return new SimpleSinkCommand.FlushResult(0, 0, errors);
    }
  }

  /** The GCS error reason and HTTP status when GCS answered, never its message. */
  private static String uploadFailed(Exception failure) {
    if (!(failure instanceof StorageException storageFailure)) {
      return UPLOAD_FAILED;
    }
    Integer status = storageFailure.getCode() > 0 ? storageFailure.getCode() : null;
    return DestinationErrors.describe(UPLOAD_FAILED, storageFailure.getReason(), status);
  }

  private static byte[] combine(List<GcsOutboundMessage> messages) {
    return messages.stream()
        .map(GcsOutboundMessage::content)
        .collect(Collectors.joining("\n"))
        .getBytes(StandardCharsets.UTF_8);
  }

  /** Uploads {@code bytes} as a new object and returns its name. */
  private String upload(byte[] bytes) {
    String objectName =
        objectPrefix
            + LocalDateTime.now().format(OBJECT_NAME_FORMATTER)
            + "-"
            + UUID.randomUUID()
            + ".jsonl";
    BlobInfo blobInfo =
        BlobInfo.newBuilder(BlobId.of(bucketName, objectName))
            .setContentType("application/x-ndjson")
            .build();
    storage.create(blobInfo, bytes);
    return objectName;
  }

  @Override
  public void close() {
    // No resources to close
  }
}
