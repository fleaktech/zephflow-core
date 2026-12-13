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
package io.fleak.zephflow.lib.commands;

import java.io.IOException;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

/**
 * Reads a response body up to {@code maxSize} bytes. A larger success body fails the response; a
 * larger error body is cut at the last whole chunk within the limit, so the error status still
 * reaches the caller.
 */
public class LimitedSizeBodyHandler implements HttpResponse.BodyHandler<String> {

  private final int maxSize;

  public LimitedSizeBodyHandler(int maxSize) {
    this.maxSize = maxSize;
  }

  @Override
  public HttpResponse.BodySubscriber<String> apply(HttpResponse.ResponseInfo responseInfo) {
    return new LimitedSizeBodySubscriber(maxSize, responseInfo.statusCode() >= 400);
  }

  static class LimitedSizeBodySubscriber implements HttpResponse.BodySubscriber<String> {

    private final int maxSize;
    private final boolean cutsLargerBody;
    private final CompletableFuture<String> result = new CompletableFuture<>();
    private final StringBuilder data = new StringBuilder();
    private Flow.Subscription subscription;
    private int totalBytesReceived = 0;

    LimitedSizeBodySubscriber(int maxSize, boolean cutsLargerBody) {
      this.maxSize = maxSize;
      this.cutsLargerBody = cutsLargerBody;
    }

    @Override
    public CompletionStage<String> getBody() {
      return result;
    }

    @Override
    public void onSubscribe(Flow.Subscription subscription) {
      this.subscription = subscription;
      subscription.request(Long.MAX_VALUE);
    }

    @Override
    public void onNext(List<ByteBuffer> items) {
      if (result.isDone()) {
        return;
      }
      for (ByteBuffer item : items) {
        int chunkSize = item.remaining();
        totalBytesReceived += chunkSize;

        if (totalBytesReceived > maxSize) {
          if (cutsLargerBody) {
            result.complete(data.toString());
          } else {
            result.completeExceptionally(
                new IOException("Response body exceeds max size of " + maxSize + " bytes."));
          }
          if (subscription != null) {
            subscription.cancel();
          }
          return;
        }

        data.append(StandardCharsets.UTF_8.decode(item));
      }
    }

    @Override
    public void onError(Throwable throwable) {
      result.completeExceptionally(throwable);
    }

    @Override
    public void onComplete() {
      result.complete(data.toString());
    }
  }
}
