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
package io.fleak.zephflow.lib.commands.kinesissource;

import static io.fleak.zephflow.lib.utils.MiscUtils.*;

import io.fleak.zephflow.lib.aws.AwsCredentialsSource;
import io.fleak.zephflow.lib.commands.source.BatchCommitStrategy;
import io.fleak.zephflow.lib.commands.source.CommitStrategy;
import io.fleak.zephflow.lib.commands.source.FetchProgress;
import io.fleak.zephflow.lib.commands.source.Fetcher;
import io.fleak.zephflow.lib.commands.source.SourceBacklog;
import io.fleak.zephflow.lib.serdes.SerializedEvent;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import lombok.NonNull;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.kinesis.common.ConfigsBuilder;
import software.amazon.kinesis.common.InitialPositionInStream;
import software.amazon.kinesis.common.InitialPositionInStreamExtended;
import software.amazon.kinesis.common.StreamIdentifier;
import software.amazon.kinesis.coordinator.Scheduler;
import software.amazon.kinesis.lifecycle.events.*;
import software.amazon.kinesis.metrics.NullMetricsFactory;
import software.amazon.kinesis.processor.*;
import software.amazon.kinesis.retrieval.KinesisClientRecord;

@Slf4j
public class KinesisSourceFetcher implements Fetcher<SerializedEvent> {

  // Checkpoints handled records once a second at most, and at the end of each fetch.
  private static final CommitStrategy COMMIT_STRATEGY = BatchCommitStrategy.ofInterval(1000);
  private static final Duration GRACEFUL_SHUTDOWN_TIMEOUT = Duration.ofSeconds(60);
  private static final Duration RUN_EXIT_TIMEOUT = Duration.ofSeconds(30);
  // KCL calls shardEnded again after its backoff when the shard end is not checkpointed in time.
  private static final Duration SHARD_END_WAIT = Duration.ofSeconds(10);
  private static final Duration SHARD_END_POLL_INTERVAL = Duration.ofMillis(100);

  private final AtomicBoolean started = new AtomicBoolean(false);
  private final AtomicReference<SchedulerRunState> runState =
      new AtomicReference<>(new SchedulerRunState(null, null));

  private final ArrayBlockingQueue<ShardRecord> recordQueue = new ArrayBlockingQueue<>(500);
  private final Map<String, Long> millisBehindByShard = new ConcurrentHashMap<>();
  private final AtomicReference<Scheduler> schedulerRef = new AtomicReference<>();
  private final AtomicReference<AutoCloseable> schedulerClients = new AtomicReference<>();
  private volatile Future<?> schedulerRun;
  private final AwsCredentialsSource credentials;
  private final Supplier<SchedulerWithClients> schedulerFactory;
  private final Duration runExitTimeout;
  private final Duration shardEndWait;
  // Set while paused: shard processors drop records instead of queueing them.
  private final AtomicBoolean releasing = new AtomicBoolean(false);
  // The last record of each shard whose checkpoint was attempted, whether or not it succeeded.
  private final Map<String, ShardRecord> lastHandledByShard = new ConcurrentHashMap<>();
  // Shards that ended while some of their records were not handled yet.
  private final Set<String> endingShards = ConcurrentHashMap.newKeySet();

  private final FetchProgress<ShardRecord> progress = new FetchProgress<>();
  private final Map<String, ShardRecord> latestHandledByShard = new LinkedHashMap<>();
  // For each event of the latest fetch, the number of drained records up to and including its own.
  private int[] drainedThroughEvent = new int[0];

  private final ExecutorService EXECUTOR =
      Executors.newSingleThreadExecutor(
          runnable -> {
            Thread thread = new Thread(runnable);
            thread.setName("KinesisSourceFetcher");
            thread.setDaemon(true);
            return thread;
          });

  /** The fetcher closes {@code credentials} when it closes. */
  public KinesisSourceFetcher(
      @NonNull KinesisSourceDto.Config config, AwsCredentialsSource credentials) {
    this.credentials = credentials;
    this.schedulerFactory = () -> newScheduler(config, credentials.provider());
    this.runExitTimeout = RUN_EXIT_TIMEOUT;
    this.shardEndWait = SHARD_END_WAIT;
    use(schedulerFactory.get());
  }

  /** A fetcher whose scheduler comes from {@code schedulerFactory}, which may return null. */
  KinesisSourceFetcher(Supplier<Scheduler> schedulerFactory) {
    this(schedulerFactory, RUN_EXIT_TIMEOUT);
  }

  KinesisSourceFetcher(Supplier<Scheduler> schedulerFactory, Duration runExitTimeout) {
    this(schedulerFactory, runExitTimeout, SHARD_END_WAIT);
  }

  KinesisSourceFetcher(
      Supplier<Scheduler> schedulerFactory, Duration runExitTimeout, Duration shardEndWait) {
    this(AwsCredentialsSource.processIdentity(), schedulerFactory, runExitTimeout, shardEndWait);
  }

  KinesisSourceFetcher(
      AwsCredentialsSource credentials,
      Supplier<Scheduler> schedulerFactory,
      Duration runExitTimeout,
      Duration shardEndWait) {
    this(
        () -> new SchedulerWithClients(schedulerFactory.get(), () -> {}),
        credentials,
        runExitTimeout,
        shardEndWait);
  }

  /** A fetcher whose schedulers, which may be null, come with the clients they run on. */
  KinesisSourceFetcher(
      Supplier<SchedulerWithClients> schedulerFactory,
      AwsCredentialsSource credentials,
      Duration runExitTimeout,
      Duration shardEndWait) {
    this.credentials = credentials;
    this.schedulerFactory = schedulerFactory;
    this.runExitTimeout = runExitTimeout;
    this.shardEndWait = shardEndWait;
    use(schedulerFactory.get());
  }

  /** The fetcher closes {@code clients} once {@code scheduler} has stopped. */
  record SchedulerWithClients(Scheduler scheduler, AutoCloseable clients) {}

  private void use(SchedulerWithClients built) {
    schedulerRef.set(built.scheduler());
    schedulerClients.set(built.clients());
  }

  private void closeSchedulerClients() throws Exception {
    AutoCloseable clients = schedulerClients.getAndSet(null);
    if (clients != null) {
      clients.close();
    }
  }

  private void closeStoppedSchedulerClients() {
    try {
      closeSchedulerClients();
    } catch (Exception e) {
      log.warn("Could not close the AWS clients of the stopped Kinesis scheduler", e);
    }
  }

  /** A fetcher with no scheduler; records reach it through {@link #newShardRecordProcessor()}. */
  KinesisSourceFetcher() {
    this(() -> null);
  }

  KinesisSourceFetcher(Duration shardEndWait) {
    this(() -> null, RUN_EXIT_TIMEOUT, shardEndWait);
  }

  private SchedulerWithClients newScheduler(
      KinesisSourceDto.Config config, AwsCredentialsProvider credentialsProvider) {
    return KinesisSchedulerClients.open(config, credentialsProvider)
        .ownedBy(clients -> new SchedulerWithClients(newScheduler(config, clients), clients));
  }

  private Scheduler newScheduler(KinesisSourceDto.Config config, KinesisSchedulerClients clients) {
    var recordProcessorFactory = new RecordProcessorFactory(this::newShardRecordProcessor);
    ConfigsBuilder configsBuilder =
        new ConfigsBuilder(
            config.getStreamName(),
            config.getApplicationName(),
            clients.kinesis(),
            clients.dynamo(),
            clients.cloudWatch(),
            UUID.randomUUID().toString(),
            recordProcessorFactory);

    if (config.isDisableMetrics()) {
      configsBuilder.metricsConfig().metricsFactory(new NullMetricsFactory());
    }

    // set the start position the first time we start reading from a stream
    var streamTracker = configureStreamTracker(config);
    var retrievalConfig = configsBuilder.retrievalConfig().streamTracker(streamTracker);

    return new Scheduler(
        configsBuilder.checkpointConfig(),
        configsBuilder.coordinatorConfig(),
        configsBuilder.leaseManagementConfig(),
        configsBuilder.lifecycleConfig(),
        configsBuilder.metricsConfig(),
        new ProcessorConfig(recordProcessorFactory),
        retrievalConfig);
  }

  ShardRecordProcessor newShardRecordProcessor() {
    return new ZephflowShardRecordProcessor(
        recordQueue,
        millisBehindByShard,
        releasing,
        lastHandledByShard,
        endingShards,
        shardEndWait);
  }

  @Override
  public SourceBacklog backlog() {
    return millisBehindByShard.values().stream()
        .max(Long::compare)
        .map(SourceBacklog::millisBehind)
        .orElse(SourceBacklog.UNKNOWN);
  }

  public void start() {
    if (!started.compareAndSet(false, true)) {
      log.warn("scheduler was already started");
      return;
    }
    var scheduler = Objects.requireNonNull(schedulerRef.get());
    var running = new SchedulerRunState(scheduler, null);
    runState.set(running);

    schedulerRun =
        EXECUTOR.submit(
            () -> {
              Exception failure = null;
              try {
                // ensure we print an error message if the scheduler fails to initialise
                scheduler.run();
              } catch (Exception e) {
                log.error(e.getMessage(), e);
                failure = e;
              } finally {
                // A scheduler replaced by resume() must not report its successor as stopped.
                runState.compareAndSet(running, new SchedulerRunState(null, failure));
              }
            });
  }

  private record SchedulerRunState(Scheduler scheduler, Exception error) {}

  private void awaitSchedulerRunExit() {
    Future<?> run = schedulerRun;
    if (run == null) {
      return;
    }
    try {
      run.get(runExitTimeout.toMillis(), TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      log.warn("Kinesis scheduler still running after {}", runExitTimeout);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (ExecutionException e) {
      log.warn("Kinesis scheduler run failed", e);
    }
  }

  private SingleStreamTracker configureStreamTracker(KinesisSourceDto.Config config) {
    InitialPositionInStreamExtended initial =
        InitialPositionInStreamExtended.newInitialPosition(InitialPositionInStream.LATEST);

    if (config.getInitialPositionTimestamp() != null) {
      initial =
          InitialPositionInStreamExtended.newInitialPositionAtTimestamp(
              config.getInitialPositionTimestamp());
    } else if (config.getInitialPosition() != null) {
      initial = InitialPositionInStreamExtended.newInitialPosition(config.getInitialPosition());
    }

    return new SingleStreamTracker(config.getStreamName(), initial);
  }

  @SneakyThrows
  @Override
  public List<SerializedEvent> fetch() {
    log.trace("KinesisSource: fetch()");
    var drained = new ArrayList<ShardRecord>();
    recordQueue.drainTo(drained, 500);

    var events = new ArrayList<SerializedEvent>(drained.size());
    var drainedThrough = new int[drained.size()];
    log.debug("Got record: {}", drained.size());

    for (int i = 0; i < drained.size(); i++) {
      var r = drained.get(i).record();
      var serializedEvent = getSerializedEvent(r, getMetadata(r));
      if (serializedEvent == null) continue;
      drainedThrough[events.size()] = i + 1;
      events.add(serializedEvent);
    }
    drainedThroughEvent = Arrays.copyOf(drainedThrough, events.size());
    markHandled(progress.next(drained));

    if (events.isEmpty()) {
      checkSchedulerIsRunning();
    }

    return events;
  }

  private void checkSchedulerIsRunning() {
    // first process all messages
    // and then throw any exceptions or report not running
    SchedulerRunState state = runState.get();
    if (state.error() != null) {
      throw new KinesisSourceFetcherError("kinesis scheduler error", state.error());
    }
    if (state.scheduler() == null) {
      throw new KinesisSourceFetcherError("The kinesis scheduler stopped running");
    }
  }

  private static @NotNull Map<String, String> getMetadata(KinesisClientRecord r) {
    Map<String, String> metadata = new HashMap<>();
    metadata.put(METADATA_KINESIS_PARTITION_KEY, r.partitionKey());
    metadata.put(METADATA_KINESIS_SEQUENCE_NUMBER, r.sequenceNumber());
    metadata.put(METADATA_KINESIS_HASH_KEY, r.explicitHashKey());
    var schema = r.schema();
    if (schema != null) {
      metadata.put(METADATA_KINESIS_SCHEMA_DATA_FORMAT, schema.getDataFormat());
      metadata.put(METADATA_KINESIS_SCHEMA_DEFINITION, schema.getSchemaDefinition());
      metadata.put(METADATA_KINESIS_SCHEMA_NAME, schema.getSchemaName());
    }
    return metadata;
  }

  private static @Nullable SerializedEvent getSerializedEvent(
      KinesisClientRecord r, Map<String, String> metadata) {
    var data = r.data();
    if (data == null) {
      return null;
    }

    var value = SdkBytes.fromByteBuffer(data).asByteArray();

    byte[] key = null;
    var hashKey = r.explicitHashKey();
    if (hashKey != null) {
      key = hashKey.getBytes(StandardCharsets.UTF_8);
    }

    return new SerializedEvent(key, value, metadata);
  }

  @Override
  public CommitStrategy commitStrategy() {
    return COMMIT_STRATEGY;
  }

  @Override
  public Committer committer() {
    return new PositionCommitter() {
      @Override
      public void commit() {
        markHandled(progress.rest());
        checkpoint(takeHandled());
      }

      @Override
      public Position positionThrough(int handledRecords) {
        int events = Math.min(handledRecords, drainedThroughEvent.length);
        markHandled(progress.through(events == 0 ? 0 : drainedThroughEvent[events - 1]));
        List<ShardRecord> handled = takeHandled();
        return () -> checkpoint(handled);
      }

      @Override
      public boolean awaitsIdleCommit() {
        return latestHandledByShard.keySet().stream().anyMatch(endingShards::contains);
      }
    };
  }

  private void markHandled(List<ShardRecord> handled) {
    for (ShardRecord shardRecord : handled) {
      latestHandledByShard.put(shardRecord.shardId(), shardRecord);
    }
  }

  private List<ShardRecord> takeHandled() {
    List<ShardRecord> handled = List.copyOf(latestHandledByShard.values());
    latestHandledByShard.clear();
    return handled;
  }

  private void checkpoint(List<ShardRecord> handled) {
    for (ShardRecord shardRecord : handled) {
      try {
        shardRecord
            .checkpointer()
            .checkpoint(
                shardRecord.record().sequenceNumber(), shardRecord.record().subSequenceNumber());
      } catch (Exception e) {
        log.error("Failed to checkpoint shard {}", shardRecord.shardId(), e);
      }
      // After the attempt, so a waiting shard end never checkpoints ahead of it.
      lastHandledByShard.put(shardRecord.shardId(), shardRecord);
    }
  }

  /**
   * Gives up every shard lease through the scheduler's graceful shutdown, so other workers take the
   * shards over; each shard processor checkpoints its last handled record on the way out. Queued
   * records were never handled and are left to the next owner.
   */
  @Override
  public void pause() {
    releasing.set(true);
    recordQueue.clear();
    Scheduler scheduler = schedulerRef.get();
    if (scheduler != null) {
      boolean graceful = false;
      try {
        graceful =
            scheduler
                .startGracefulShutdown()
                .get(GRACEFUL_SHUTDOWN_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        if (!graceful) {
          log.warn("Kinesis graceful shutdown did not complete; leases will expire instead");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      } catch (Exception e) {
        log.warn("Kinesis graceful shutdown failed; leases will expire instead", e);
      }
      if (!graceful) {
        scheduler.shutdown();
      }
      awaitSchedulerRunExit();
      closeStoppedSchedulerClients();
    }
    recordQueue.clear();
    progress.next(List.of());
    latestHandledByShard.clear();
    lastHandledByShard.clear();
    endingShards.clear();
    drainedThroughEvent = new int[0];
    millisBehindByShard.clear();
  }

  @Override
  public void resume() {
    recordQueue.clear();
    awaitSchedulerRunExit();
    closeStoppedSchedulerClients();
    releasing.set(false);
    SchedulerWithClients next = schedulerFactory.get();
    if (next.scheduler() == null) {
      return;
    }
    use(next);
    started.set(false);
    start();
  }

  record ShardRecord(
      String shardId, RecordProcessorCheckpointer checkpointer, KinesisClientRecord record) {}

  @SneakyThrows
  @Override
  public void close() throws IOException {
    try (credentials;
        AutoCloseable clients = this::closeSchedulerClients) {
      releasing.set(true);
      var scheduler = schedulerRef.get();
      if (scheduler != null) {
        scheduler.shutdown();
      }

      EXECUTOR.shutdown();
      if (!EXECUTOR.awaitTermination(5, TimeUnit.SECONDS)) {
        EXECUTOR.shutdownNow();
      }
      started.set(false);
    }
  }

  public static class RecordProcessorFactory implements ShardRecordProcessorFactory {

    private final Supplier<ShardRecordProcessor> processors;

    private RecordProcessorFactory(Supplier<ShardRecordProcessor> processors) {
      this.processors = processors;
    }

    @Override
    public ShardRecordProcessor shardRecordProcessor(StreamIdentifier streamIdentifier) {
      return shardRecordProcessor();
    }

    @Override
    public ShardRecordProcessor shardRecordProcessor() {
      return processors.get();
    }
  }

  @Slf4j
  public static class ZephflowShardRecordProcessor implements ShardRecordProcessor {

    private final BlockingQueue<ShardRecord> records;
    private final Map<String, Long> millisBehindByShard;
    private final AtomicBoolean releasing;
    private final Map<String, ShardRecord> lastHandledByShard;
    private final Set<String> endingShards;
    private final Duration shardEndWait;
    private String shardId;
    private ShardRecord lastQueued;

    private ZephflowShardRecordProcessor(
        BlockingQueue<ShardRecord> records,
        Map<String, Long> millisBehindByShard,
        AtomicBoolean releasing,
        Map<String, ShardRecord> lastHandledByShard,
        Set<String> endingShards,
        Duration shardEndWait) {
      log.info("Starting ZephflowShardRecordProcessor processor");
      this.records = records;
      this.millisBehindByShard = millisBehindByShard;
      this.releasing = releasing;
      this.lastHandledByShard = lastHandledByShard;
      this.endingShards = endingShards;
      this.shardEndWait = shardEndWait;
    }

    @Override
    public void initialize(InitializationInput initializationInput) {
      log.info("Initializing KinesisSourceFetcher: {}", initializationInput.toString());
      shardId = initializationInput.shardId();
    }

    @SneakyThrows
    @Override
    public void processRecords(ProcessRecordsInput processRecordsInput) {
      // Kinesis consumer uses a push model to get records, while the Zephflow source commands are
      // pull based.
      // To bridge this we push data to a blocking queue which Zephflow will pull from as it
      // processes the records.
      Long millisBehind = processRecordsInput.millisBehindLatest();
      if (millisBehind != null) {
        millisBehindByShard.put(shardId, millisBehind);
      }
      var checkpointer = processRecordsInput.checkpointer();
      for (var record : processRecordsInput.records()) {
        try {
          log.debug("Got record: {}", record);
          ShardRecord shardRecord = new ShardRecord(shardId, checkpointer, record);
          // Also a dropped record: it is never handled, so this processor never ends the shard.
          lastQueued = shardRecord;
          do {
            if (releasing.get()) {
              return;
            }
          } while (!records.offer(shardRecord, 100, TimeUnit.MILLISECONDS));
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          log.warn("Interrupted while adding to queue", e);
          return;
        }
      }
    }

    @Override
    public void leaseLost(LeaseLostInput leaseLostInput) {
      log.info("Lease lost: {}", leaseLostInput);
      millisBehindByShard.remove(shardId);
      lastHandledByShard.remove(shardId);
      endingShards.remove(shardId);
    }

    /**
     * Checkpoints the end of the shard only once every record queued from it has been handled, so
     * that a worker killed before then reads the shard again instead of losing its last records.
     */
    @Override
    public void shardEnded(ShardEndedInput shardEndedInput) {
      log.info("Shard ended: {}", shardEndedInput);
      if (!awaitQueuedRecordsHandled()) {
        log.info(
            "Shard {} ended with records not handled yet; its end is checkpointed later", shardId);
        return;
      }
      endingShards.remove(shardId);
      millisBehindByShard.remove(shardId);
      lastHandledByShard.remove(shardId);
      try {
        shardEndedInput.checkpointer().checkpoint();
      } catch (Exception e) {
        log.error("Error checkpointing at shard end: {}", e, e);
      }
    }

    /** False when the wait runs out, or the fetcher releases its shards and drops their records. */
    private boolean awaitQueuedRecordsHandled() {
      endingShards.add(shardId);
      long deadline = System.nanoTime() + shardEndWait.toNanos();
      while (lastQueued != null && !lastQueued.equals(lastHandledByShard.get(shardId))) {
        if (releasing.get() || System.nanoTime() >= deadline) {
          return false;
        }
        try {
          Thread.sleep(SHARD_END_POLL_INTERVAL.toMillis());
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return false;
        }
      }
      lastQueued = null;
      return true;
    }

    @Override
    public void shutdownRequested(ShutdownRequestedInput shutdownRequestedInput) {
      // Records still queued here are not handled yet; only the last handled one is checkpointed.
      log.info("Shutdown requested: {}", shutdownRequestedInput);
      millisBehindByShard.remove(shardId);
      ShardRecord handled = lastHandledByShard.get(shardId);
      if (handled == null) {
        return;
      }
      try {
        shutdownRequestedInput
            .checkpointer()
            .checkpoint(handled.record().sequenceNumber(), handled.record().subSequenceNumber());
      } catch (Exception e) {
        log.error("Failed to checkpoint shard {} on shutdown", shardId, e);
      }
    }
  }
}
