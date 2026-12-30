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

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import javax.annotation.Nullable;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.utils.SdkAutoCloseable;

/**
 * What the AWS clients of one owner sign with. For a role it holds the session and renews it, so
 * the owner closes it after its clients.
 */
public final class AwsCredentialsSource implements AutoCloseable {
  private static final AwsCredentialsSource PROCESS_IDENTITY =
      new AwsCredentialsSource(null, List.of());

  @Nullable private final AwsCredentialsProvider provider;
  private final List<SdkAutoCloseable> owned;
  private final AtomicBoolean closed = new AtomicBoolean();

  /**
   * @param provider never closeable itself: an AWS client closes a closeable provider when the
   *     client closes, and one source can serve several clients
   */
  AwsCredentialsSource(@Nullable AwsCredentialsProvider provider, List<SdkAutoCloseable> owned) {
    this.provider = provider;
    this.owned = owned;
  }

  /** The clients use the SDK's default credential chain. */
  public static AwsCredentialsSource processIdentity() {
    return PROCESS_IDENTITY;
  }

  static AwsCredentialsSource signingWith(AwsCredentials credentials) {
    return new AwsCredentialsSource(StaticCredentialsProvider.create(credentials), List.of());
  }

  /** Null for the identity of the process. */
  public @Nullable AwsCredentialsProvider provider() {
    return provider;
  }

  /**
   * Builds what will close this source after its clients. When that cannot be built nothing owns
   * the source, so it is closed here.
   */
  public <T> T ownedBy(Function<AwsCredentialsSource, T> owner) {
    try {
      return owner.apply(this);
    } catch (RuntimeException | Error failure) {
      close();
      throw failure;
    }
  }

  @Override
  public void close() {
    if (closed.compareAndSet(false, true)) {
      owned.forEach(SdkAutoCloseable::close);
    }
  }
}
