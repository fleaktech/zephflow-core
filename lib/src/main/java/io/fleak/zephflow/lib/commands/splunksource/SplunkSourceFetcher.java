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
package io.fleak.zephflow.lib.commands.splunksource;

import io.fleak.zephflow.lib.commands.source.CommitStrategy;
import io.fleak.zephflow.lib.commands.source.Fetcher;
import io.fleak.zephflow.lib.commands.source.NoCommitStrategy;
import io.fleak.zephflow.lib.commands.splunksource.SplunkSearchClient.JobStatus;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@RequiredArgsConstructor
public class SplunkSourceFetcher implements Fetcher<Map<String, String>> {

  private static final int POLL_INTERVAL_MS = 1000;

  private final SplunkSourceDto.Config config;
  private final SplunkSearchClient client;

  private String sid;
  private int currentOffset = 0;
  private long totalResultCount = -1;

  @Override
  public List<Map<String, String>> fetch() {
    try {
      if (sid == null) {
        initializeJob();
      }

      if (isExhausted()) {
        return List.of();
      }

      log.debug("Fetching batch at offset {} (total: {})", currentOffset, totalResultCount);
      List<Map<String, String>> results = client.results(sid, currentOffset, config.getBatchSize());

      currentOffset += results.size();
      if (totalResultCount < 0 && results.size() < config.getBatchSize()) {
        totalResultCount = currentOffset;
      }
      log.info("Fetched {} events from Splunk (offset now: {})", results.size(), currentOffset);
      return results;
    } catch (Exception e) {
      if (currentOffset > 0) {
        throw new SplunkSourceFetcherError(notAllRead(e), e);
      }
      throw new RuntimeException("Failed to fetch data from Splunk", e);
    }
  }

  private String notAllRead(Exception failure) {
    return "Not all input was read (events read: "
        + currentOffset
        + (totalResultCount < 0 ? "" : " of " + totalResultCount)
        + "): "
        + (failure instanceof SplunkSourceFetcherError
            ? failure.getMessage()
            : "reading the next results from Splunk failed.");
  }

  private void initializeJob() throws IOException {
    log.info("Creating Splunk search job for query: {}", config.getSearchQuery());
    sid =
        client.createJob(config.getSearchQuery(), config.getEarliestTime(), config.getLatestTime());

    log.info("Polling for job completion (job ID: {})", sid);
    long timeoutMs = config.getJobInitTimeoutMs();
    long startTime = System.currentTimeMillis();

    JobStatus status = client.jobStatus(sid);
    while (!status.done() || status.failed()) {
      if (status.failed()) {
        throw new SplunkSourceFetcherError(
            "The Splunk search job failed. Check the search query and the time range.");
      }
      if (timeoutMs > 0 && System.currentTimeMillis() - startTime >= timeoutMs) {
        client.cancel(sid);
        throw new SplunkSourceFetcherError(
            String.format("Splunk job timed out after %d ms (job ID: %s)", timeoutMs, sid));
      }
      waitBeforeThePoll();
      status = client.jobStatus(sid);
    }

    totalResultCount = status.resultCount();
    log.info("Job completed. Total result count: {}", totalResultCount);
  }

  /** Waits before the next poll; an interrupt ends the polling and stays set. */
  private static void waitBeforeThePoll() {
    try {
      Thread.sleep(POLL_INTERVAL_MS);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new SplunkSourceFetcherError("Polling the Splunk search job was interrupted.");
    }
  }

  @Override
  public boolean isExhausted() {
    return totalResultCount >= 0 && currentOffset >= totalResultCount;
  }

  @Override
  public CommitStrategy commitStrategy() {
    return NoCommitStrategy.INSTANCE;
  }

  /**
   * Cancels the job, then closes the client, also when the cancel fails. An interrupt of the thread
   * is set aside for the cancel, so that the job is cancelled also when the source was interrupted,
   * and set again after.
   */
  @Override
  public void close() {
    boolean interrupted = Thread.interrupted();
    try {
      if (sid != null) {
        client.cancel(sid);
      }
    } catch (Exception e) {
      log.warn("Cancelling the Splunk search job failed ({})", e.getClass().getSimpleName());
    } finally {
      client.close();
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
