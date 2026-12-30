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
package io.fleak.zephflow.runner;

import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_NAME_INPUT_EVENT_COUNT;
import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_TAG_ENV;
import static io.fleak.zephflow.lib.utils.MiscUtils.METRIC_TAG_SERVICE;

import com.google.common.base.Preconditions;
import io.fleak.zephflow.api.*;
import io.fleak.zephflow.api.execution.RunObserver;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.NodeExecutionException;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import io.fleak.zephflow.runner.spi.CommandProvider;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.CancellationException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;

/** Created by bolei on 2/28/25 */
@Slf4j
public record DagExecutor(
    JobConfig jobConfig, DagCompiler dagCompiler, MetricClientProvider metricClientProvider) {
  public static DagExecutor createDagExecutor(
      JobConfig jobConfig, MetricClientProvider metricClientProvider) {

    // --- SPI Discovery and Command Aggregation ---

    Map<String, CommandFactory> aggregatedCommands = loadCommands();
    return createDagExecutor(jobConfig, aggregatedCommands, metricClientProvider);
  }

  public static Map<String, CommandFactory> loadCommands() {
    Map<String, CommandFactory> aggregatedCommands = new HashMap<>();
    ServiceLoader<CommandProvider> loader = ServiceLoader.load(CommandProvider.class);

    log.info("Discovering command providers...");
    for (CommandProvider provider : loader) {
      String providerName = provider.getClass().getName();
      log.info("Loading commands from provider: {}", providerName);
      try {
        Map<String, CommandFactory> providerCommands = provider.getCommands();
        if (providerCommands == null) {
          continue;
        }
        providerCommands.forEach(
            (key, value) -> {
              if (aggregatedCommands.containsKey(key)) {
                throw new IllegalStateException("Duplicate command detected: " + key);
              }
              log.info("Loading command: {}", key);
              aggregatedCommands.put(key, value);
            });

      } catch (Exception e) {
        log.error("Failed to load commands from provider {}: {}", providerName, e.getMessage());
        throw e;
      }
    }

    if (aggregatedCommands.isEmpty()) {
      System.err.println(
          "Warning: No commands were discovered. Check classpath and META-INF/services configuration.");
      System.exit(1);
    }
    return aggregatedCommands;
  }

  public static DagExecutor createDagExecutor(
      JobConfig jobConfig,
      Map<String, CommandFactory> commandFactoryMap,
      MetricClientProvider metricClientProvider) {
    DagCompiler compiler = new DagCompiler(commandFactoryMap);
    return new DagExecutor(jobConfig, compiler, metricClientProvider);
  }

  public void executeDag() throws Exception {
    executeDagWithRunFiles(null, null);
  }

  /**
   * Also keeps {@code statsFile} up to date and follows {@code controlFile} while the source runs;
   * either may be null.
   *
   * @return whether the run ended because it drained at the control file's request
   */
  public boolean executeDagWithRunFiles(Path statsFile, Path controlFile) throws Exception {
    applyLogLevel(jobConfig.getDagDefinition().getJobContext());
    var compiledDag = dagCompiler.compile(jobConfig.getDagDefinition(), true);
    Pair<Dag<OperatorCommand>, Dag<OperatorCommand>> entryNodesDagAndRest =
        Dag.splitEntryNodesAndRest(compiledDag);
    Preconditions.checkArgument(
        CollectionUtils.size(entryNodesDagAndRest.getKey().getNodes()) == 1,
        "dag executor only supports dag with exactly one entry node");
    Node<OperatorCommand> entryNode =
        new ArrayList<>(entryNodesDagAndRest.getKey().getNodes()).getFirst();
    Preconditions.checkArgument(entryNode.getNodeContent() instanceof SourceCommand);
    SourceCommand sourceCommand = (SourceCommand) entryNode.getNodeContent();
    List<Edge> edgesFromSource = new ArrayList<>(entryNodesDagAndRest.getKey().getEdges());
    String sourceNodeId = entryNode.getId();
    Dag<OperatorCommand> subDagWithoutSource = entryNodesDagAndRest.getValue();
    DagRunCounters counters = createCounters();
    DagProgram program = prepareProgram(sourceNodeId, edgesFromSource, subDagWithoutSource);
    NoSourceDagRunner noSourceDagRunner =
        new NoSourceDagRunner(
            program,
            edgesFromSource,
            subDagWithoutSource,
            metricClientProvider,
            counters,
            jobConfig.getDagDefinition().getJobContext().getDlqConfig() != null);
    ShutdownFlushHook shutdownFlushHook =
        new ShutdownFlushHook(sourceCommand, noSourceDagRunner, ShutdownFlushHook.DEFAULT_TIMEOUT);
    List<OperatorCommand> downstreamCommands =
        subDagWithoutSource.getNodes().stream().map(Node::getNodeContent).toList();
    Supplier<RunStats.BufferState> bufferState =
        () -> RunStats.bufferState(downstreamCommands, !noSourceDagRunner.isTerminated());
    DrainControl drainControl = new DrainControl(controlFile, sourceCommand, bufferState);
    RunStatsFileWriter statsWriter = null;
    try {
      if (statsFile != null && "grid".equals(jobConfig.getService())) {
        try {
          var observer = ServiceLoader.load(RunObserver.class).findFirst().orElse(null);
          if (observer != null) {
            observer.start(statsFile, sourceNodeId);
            sourceCommand.setRunObserver(observer);
            noSourceDagRunner.observeWith(observer);
          }
        } catch (RuntimeException
            | ServiceConfigurationError
            | LinkageError
            | AssertionError ignored) {
          log.warn("Run observations unavailable");
        }
      }
      // Initialize source command before execution
      sourceCommand.initialize(metricClientProvider);
      shutdownFlushHook.install();
      if (sourceCommand.confirmsDeliveryBeforeCommit()) {
        noSourceDagRunner.deferDeliveryConfirmation();
      } else if (sourceCommand.takesRejectionsOfHeldRecords()) {
        noSourceDagRunner.reportRejectionsOfHeldRecords();
      }
      if (statsFile != null || controlFile != null) {
        // Sinks find a previous run's store-and-forward backlog only once initialized.
        try {
          noSourceDagRunner.initializeCommands();
        } catch (Exception e) {
          log.warn("Failed to initialize the pipeline; retrying on the first event", e);
        }
      }
      if (statsFile != null) {
        statsWriter =
            RunStatsFileWriter.start(
                statsFile,
                () ->
                    RunStats.collect(
                        sourceNodeId,
                        sourceCommand,
                        bufferState.get(),
                        drainControl.state(),
                        drainControl.supportsDrain(),
                        metricClientProvider instanceof RunSummaryMetricClientProvider summary
                            ? summary.nodeCounterTotal(sourceNodeId, METRIC_NAME_INPUT_EVENT_COUNT)
                            : null));
      }
      drainControl.start(DrainControl.POLL_INTERVAL);

      // Streaming path is long-lived, so time-triggered windows get a background flush thread.
      // No-op unless the DAG actually contains a windowed node.
      noSourceDagRunner.startFlushScheduler(jobConfig.getJobId());

      sourceCommand.execute(
          jobConfig.getJobId(),
          new SourceEventAcceptor() {
            @Override
            public void terminate() {
              noSourceDagRunner.terminate();
            }

            @Override
            public void checkLastWrites() {
              noSourceDagRunner.checkLastWrites();
            }

            @Override
            public void beforeCommit() {
              noSourceDagRunner.awaitDeliveryConfirmation();
            }

            @Override
            public DeliveryCheck markDelivery() {
              return noSourceDagRunner.markDelivery();
            }

            @Override
            public DeliveryCheck markHandled() {
              return noSourceDagRunner.markHandled();
            }

            @Override
            public DeliveryCheck markHandled(Collection<List<RecordFleakData>> inputs) {
              return noSourceDagRunner.markHandled(inputs);
            }

            @Override
            public List<RejectedInput> takeRejectedInputs() {
              return noSourceDagRunner.takeRejectedInputs();
            }

            @Override
            public boolean holdsRecords() {
              return noSourceDagRunner.holdsRecords();
            }

            @Override
            public List<RejectedInput> takeKnownRejectedInputs() {
              return noSourceDagRunner.takeKnownRejectedInputs();
            }

            @Override
            public List<RejectedInput> takeLastRejectedInputs() {
              return noSourceDagRunner.takeLastRejectedInputs();
            }

            @Override
            public Future<?> finishWrites() {
              return noSourceDagRunner.finishWrites(jobConfig.getJobId());
            }

            @Override
            public void accept(List<RecordFleakData> recordFleakData) {
              try {
                noSourceDagRunner.run(
                    recordFleakData,
                    jobConfig.getJobId(),
                    new NoSourceDagRunner.DagRunConfig(true, false));
              } catch (NodeExecutionException | PipelineTerminatedException e) {
                throw e;
              } catch (Exception e) {
                throw new NodeExecutionException(sourceNodeId, "unknown", e.getMessage(), e);
              }
            }
          });
    } finally {
      drainControl.close();
      if (statsWriter != null) {
        statsWriter.close();
      }
      try {
        sourceCommand.terminate();
        noSourceDagRunner.terminate();
      } finally {
        shutdownFlushHook.pipelineFinished();
      }
    }
    return drainControl.state() == RunStats.DrainState.DRAINED;
  }

  // Only the optional stage can fall back. Keep validation, initialization and all I/O outside it.
  private DagProgram prepareProgram(
      String sourceId, List<Edge> sourceEdges, Dag<OperatorCommand> dag)
      throws InterruptedException {
    if (!"grid".equals(jobConfig.getService())) return null;
    var definition = jobConfig.getDagDefinition();
    if (!definition.isCompiledDagEnabled() || definition.getJobContext().isBoundedExecution()) {
      log.info("DAG execution mode=standard");
      return null;
    }

    checkInterrupted();
    long started = System.nanoTime();
    DagProgram program;
    try {
      program = DagProgramCompiler.compile(sourceId, sourceEdges, dag, definition.getDag());
    } catch (CancellationException | PipelineTerminatedException cancelled) {
      throw cancelled;
    } catch (Exception | LinkageError failure) {
      checkInterrupted();
      String reason =
          switch (failure) {
            case DagProgramCompiler.LimitExceeded ignored -> "generation_limit";
            case UnsupportedOperationException ignored -> "compiler_unavailable";
            case LinkageError ignored -> "linkage_failure";
            case ReflectiveOperationException ignored -> "binding_failure";
            case IllegalArgumentException ignored -> "generation_rejected";
            default -> "preparation_failed";
          };
      log.warn(
          "DAG execution mode=standard fallback=true reason={} generationMs={}",
          reason,
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
      return null;
    }
    checkInterrupted();
    log.info(
        "DAG execution mode=compiled specialized={} ordinary={} generationMs={}",
        program.specialized(),
        dag.getNodes().size() - program.specialized(),
        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
    return program;
  }

  private static void checkInterrupted() throws InterruptedException {
    if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
  }

  static void applyLogLevel(JobContext jobContext) {
    if (jobContext == null || StringUtils.isBlank(jobContext.getLogLevel())) {
      return;
    }
    Level level = Level.toLevel(jobContext.getLogLevel(), null);
    if (level == null) {
      log.warn("Invalid log level '{}', ignoring", jobContext.getLogLevel());
      return;
    }
    log.info("Setting log level to {} for io.fleak.zephflow", level);
    Configurator.setLevel("io.fleak.zephflow", level);
  }

  private DagRunCounters createCounters() {
    Map<String, String> basicTags =
        Map.of(
            METRIC_TAG_SERVICE, jobConfig.getService(),
            METRIC_TAG_ENV, jobConfig.getEnvironment());
    Map<String, String> metricTags = new HashMap<>(basicTags);
    JobContext jobContext = jobConfig.getDagDefinition().getJobContext();
    if (jobContext != null && jobContext.getMetricTags() != null) {
      metricTags.putAll(jobContext.getMetricTags());
      jobContext.setMetricTags(metricTags);
    }
    return DagRunCounters.createPipelineCounters(metricClientProvider, metricTags);
  }
}
