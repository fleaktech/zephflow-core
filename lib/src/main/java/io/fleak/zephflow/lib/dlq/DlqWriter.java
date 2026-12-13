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
import java.util.List;
import java.util.Optional;
import org.apache.commons.lang3.exception.ExceptionUtils;
import software.amazon.awssdk.awscore.exception.AwsServiceException;

/** Created by bolei on 11/5/24 */
public abstract class DlqWriter implements Closeable {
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
   * Returns once every dead letter written so far has been uploaded, or counted as not written when
   * its upload failed. A source calls it before it commits past a dead-lettered record, so a crash
   * cannot lose a record that is neither in the output nor in the DLQ.
   */
  public void flush() {}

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
