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
package io.fleak.zephflow.lib.commands.source;

import io.fleak.zephflow.api.execution.RunObserver;
import java.io.Closeable;
import java.util.List;

/** Created by bolei on 11/5/24 */
public interface Fetcher<T> extends Closeable {

  List<T> fetch();

  /**
   * Returns true if this fetcher has exhausted its data source and will never produce more data.
   * Once this returns true, it should continue returning true.
   *
   * <p>Infinite sources (Kafka, Kinesis) should always return false. Finite sources (File, Splunk,
   * paginated APIs) should return true when exhausted.
   *
   * @return true if no more data will ever be available
   */
  default boolean isExhausted() {
    return false;
  }

  /** Reports the position paired with this conversion in the current fetch. */
  default void observe(int index, ConvertedResult<?> result, RunObserver observer) {}

  /** Safe to call from any thread; sources that cannot read their backlog report unknown. */
  default SourceBacklog backlog() {
    return SourceBacklog.UNKNOWN;
  }

  /**
   * Called on the fetching thread when the source pauses, after everything handled has been
   * committed. A fetcher whose consumer group shares the input commits synchronously here and gives
   * up its partitions, shards or leases so other consumers take them over.
   */
  default void pause() {}

  /** Called on the fetching thread when a paused source resumes; reverses {@link #pause}. */
  default void resume() {}

  default Fetcher.Committer committer() {
    return null;
  }

  /**
   * Returns the commit strategy for this fetcher. The default strategy commits after each record to
   * maintain backward compatibility.
   *
   * @return the commit strategy to use
   */
  default CommitStrategy commitStrategy() {
    return PerRecordCommitStrategy.INSTANCE;
  }

  @FunctionalInterface
  interface Committer {
    void commit() throws Exception;

    /**
     * Commits the read position just past the first {@code handledRecords} records of the latest
     * fetch; records of earlier fetches have all been handled. The default commits everything
     * fetched so far, so a fetcher that returns more than one record per fetch must override it.
     */
    default void commitThrough(int handledRecords) throws Exception {
      commit();
    }
  }

  /**
   * A committer whose read positions can still be committed after newer fetches. A position may
   * cover only the partitions read since the one taken before it, so the source commits every
   * position in the order taken, each once the sinks have delivered every record before it; a sink
   * that holds records in memory never has them committed away.
   */
  interface PositionCommitter extends Committer {

    /**
     * The read position just past the first {@code handledRecords} records of the latest fetch.
     * Called on the fetching thread; the position is committed later on the same thread.
     */
    Position positionThrough(int handledRecords);

    /**
     * True when records handled in earlier fetches wait for a commit that no later record may
     * bring, such as the last records of an input that has ended. The source then takes a position
     * while its input is idle. Called on the fetching thread.
     */
    default boolean awaitsIdleCommit() {
      return false;
    }

    @Override
    default void commitThrough(int handledRecords) throws Exception {
      positionThrough(handledRecords).commit();
    }
  }

  @FunctionalInterface
  interface Position {
    void commit() throws Exception;
  }
}
