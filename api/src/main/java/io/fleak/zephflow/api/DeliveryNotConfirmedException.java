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
package io.fleak.zephflow.api;

/**
 * Thrown by {@link SourceEventAcceptor#beforeCommit} when records handed over may not have reached
 * their sinks. Unless the source was stopping anyway, the run must end as failed, so that it is
 * retried from the last committed position.
 */
public class DeliveryNotConfirmedException extends RuntimeException {
  private final String nodeId;

  public DeliveryNotConfirmedException(String nodeId, Throwable cause) {
    super("Sink " + nodeId + " could not confirm delivery: " + cause.getMessage(), cause);
    this.nodeId = nodeId;
  }

  public String getNodeId() {
    return nodeId;
  }
}
