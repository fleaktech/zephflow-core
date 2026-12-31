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
package io.fleak.zephflow.lib.dlq;

import com.google.cloud.BaseServiceException;
import io.fleak.zephflow.lib.deadletter.DeadLetter;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import org.apache.commons.lang3.exception.ExceptionUtils;
import software.amazon.awssdk.awscore.exception.AwsServiceException;

/** Created by bolei on 11/5/24 */
public abstract class DlqWriter implements Closeable {
  /** How long a batch run waits for the storage before it fails. */
  public static final Duration BATCH_RUN_RETRY_LIMIT = Duration.ofMinutes(15);

  public void writeToDlq(
      long processingTs, SerializedEvent serializedEvent, String errorMsg, String nodeId) {
    DeadLetter.Builder builder =
        DeadLetter.newBuilder()
            .setProcessingTimestamp(processingTs)
            .setErrorMessage(errorMsg)
            .setNodeId(nodeId)
            .setMetadata(serializedEvent.metadata());

    Optional.ofNullable(serializedEvent.key()).ifPresent(k -> builder.setKey(ByteBuffer.wrap(k)));
    Optional.ofNullable(serializedEvent.value())
        .ifPresent(v -> builder.setValue(ByteBuffer.wrap(v)));
    DeadLetter deadLetter = builder.build();
    doWrite(deadLetter);
  }

  protected abstract void doWrite(DeadLetter deadLetter);

  /**
   * Returns once every dead letter written so far has been uploaded, waiting for as long as the
   * storage cannot be written. A source calls it before it commits past a dead-lettered record, so
   * a record that is neither in the output nor in the DLQ is read again.
   *
   * @throws DeadLetterNotStoredException when the wait ended without storing them
   */
  public void flush() {}

  /** Ends the wait for the storage after {@code limit}; without it the wait has no end. */
  public void limitRetries(Duration limit) {}

  /**
   * For a source that cannot read a record again: waiting would lose the records behind it, so a
   * batch is dropped after a few attempts.
   */
  public void allowDropping() {}

  /** The source is stopping: an upload in progress gets a few seconds and is not retried. */
  public void stopRetrying() {}

  /**
   * Uploads these dead letters past the buffer and returns once they are stored. After {@link
   * #limitRetries} it waits for the storage up to that limit, or until {@link #stopRetrying};
   * without a limit it fails with the storage's own exception after a few attempts.
   *
   * @throws DeadLetterNotStoredException only with a limit, when the wait ended without storing
   *     them
   */
  public void writeNow(List<DeadLetter> deadLetters) throws IOException {
    throw new UnsupportedOperationException(getClass().getSimpleName() + " cannot write now");
  }

  public abstract void open();

  /**
   * Exception class, HTTP status and error code only: messages of storage servers and of
   * serializers are not ours to vouch for and must not carry record content or keys into logs.
   */
  protected static String describeFailure(Exception exception) {
    String description = exception.getClass().getSimpleName();
    if (exception instanceof AwsServiceException serviceException) {
      String errorCode =
          serviceException.awsErrorDetails() == null
              ? null
              : serviceException.awsErrorDetails().errorCode();
      description += ", status " + serviceException.statusCode() + ", error code " + errorCode;
    } else if (exception instanceof BaseServiceException serviceException) {
      description +=
          ", status " + serviceException.getCode() + ", reason " + serviceException.getReason();
    }
    Throwable rootCause = ExceptionUtils.getRootCause(exception);
    if (rootCause != exception) {
      description += ", caused by " + rootCause.getClass().getSimpleName();
    }
    return description;
  }
}
