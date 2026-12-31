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

import static io.fleak.zephflow.lib.utils.JsonUtils.toJsonString;
import static io.fleak.zephflow.lib.utils.MiscUtils.*;
import static io.fleak.zephflow.runner.DagResult.sinkResultToOutputEvent;

import com.google.common.base.Preconditions;
import com.google.common.collect.MapMaker;
import io.fleak.zephflow.api.CommitBarrierSink;
import io.fleak.zephflow.api.DeliveryCheck;
import io.fleak.zephflow.api.DeliveryNotConfirmedException;
import io.fleak.zephflow.api.EndOfInputFlushable;
import io.fleak.zephflow.api.ErrorOutput;
import io.fleak.zephflow.api.ExecutionContext;
import io.fleak.zephflow.api.KeyedStatefulCommand;
import io.fleak.zephflow.api.OperatorCommand;
import io.fleak.zephflow.api.PipelineTerminatedException;
import io.fleak.zephflow.api.RecordHolder;
import io.fleak.zephflow.api.RecordsNotDeliveredException;
import io.fleak.zephflow.api.ScalarCommand;
import io.fleak.zephflow.api.ScalarSinkCommand;
import io.fleak.zephflow.api.SourceEventAcceptor;
import io.fleak.zephflow.api.WindowFlushable;
import io.fleak.zephflow.api.execution.*;
import io.fleak.zephflow.api.execution.ExecutionObserver.Invocation;
import io.fleak.zephflow.api.execution.ExecutionObserver.Phase;
import io.fleak.zephflow.api.execution.ExecutionObserver.Side;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import io.fleak.zephflow.api.structure.RecordFleakData;
import io.fleak.zephflow.lib.commands.FleakErrorText;
import io.fleak.zephflow.lib.commands.NodeExecutionException;
import io.fleak.zephflow.lib.commands.assertion.AssertionCommand;
import io.fleak.zephflow.runner.dag.Dag;
import io.fleak.zephflow.runner.dag.Edge;
import io.fleak.zephflow.runner.dag.Node;
import java.lang.ref.WeakReference;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import lombok.Builder;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.slf4j.MDC;

/**
 * Created by bolei on 3/4/25
 *
 * <p>Single-threaded, synchronous DFS over the source-less DAG: each {@link #run} walks the graph
 * on the caller's thread.
 *
 * <p>Two independent, related mechanisms guard keyed reduction commands:
 *
 * <ul>
 *   <li>The {@link #pipelineLock} is taken by {@code run} whenever the DAG contains any {@link
 *       KeyedStatefulCommand} node (per-key reduction state, keyed by time OR count — e.g. a
 *       windowed aggregation, or an event-driven throttle). That state is NOT thread-safe, so the
 *       lock serializes {@code run} both against the flush thread and against any concurrent {@code
 *       run} caller (e.g. a future multi-threaded source). Stateless pipelines take no lock, so
 *       they are unaffected.
 *   <li>The background flush scheduler (see {@link #startFlushScheduler}) is started only when the
 *       DAG contains a {@link WindowFlushable} node — the narrower subset that must fire a
 *       time-triggered window even when no input arrives. Count-only keyed commands (e.g. throttle)
 *       are stateful but not flushable, so they take the lock but spawn no flush thread.
 * </ul>
 *
 * <p>At end of input, {@link EndOfInputFlushable} nodes emit their pending output in topological
 * order, so an upstream node's flushed records reach a downstream stateful node before that node
 * flushes. A bounded caller (test run, inspection) declares end of input via {@link #run(List,
 * String, DagRunConfig, boolean)} and gets the output in the returned {@link DagResult}; {@link
 * #terminate} does the same for a finishing or shutting-down pipeline, routing to still-open sinks.
 */
@Slf4j
public class NoSourceDagRunner {

  private static final long DEFAULT_FLUSH_TICK_MS = 1000L;

  /** How long sink writes may take once a termination that names no deadline starts. */
  static final Duration DEFAULT_TERMINATION_TIMEOUT = Duration.ofMinutes(2);

  private static final long DEADLINE_CHECK_MILLIS = 100;

  private static final DagRunConfig FLUSH_RUN_CONFIG = new DagRunConfig(false, false);
  private static final NodeFlush END_OF_INPUT_FLUSH =
      (command, callingUser) ->
          ((EndOfInputFlushable) command)
              .flushAtEndOfInput(callingUser, command.getExecutionContext());
  private static final NodeFlush WINDOW_TIMER_FLUSH =
      (command, callingUser) ->
          ((WindowFlushable) command).flush(callingUser, command.getExecutionContext(), false);

  @NonNull private final List<Edge> edgesFromSource;
  private final Dag<OperatorCommand> compiledDagWithoutSource;
  private final Set<String> notMatchedFilterNodeIds;
  private final MetricClientProvider metricClientProvider;
  private final DagRunCounters counters;
  private final boolean useDlq;
  private boolean attributesWrites;
  private boolean tracesRecords;
  // Weak keys compare by identity and hold a record only while a sink may still reject its output
  private final Map<RecordFleakData, MadeFrom> madeFromByRecord =
      new MapMaker().weakKeys().makeMap();
  // Not from a sink: records released from an earlier input that failed in the run of a later one,
  // and rejections taken while the sinks closed
  private final Queue<SourceEventAcceptor.RejectedInput> earlierRejections =
      new ConcurrentLinkedQueue<>();
  // As above, during termination. Only a source that never commits takes them: another reads the
  // records again
  private final Queue<SourceEventAcceptor.RejectedInput> lastRejections =
      new ConcurrentLinkedQueue<>();
  private volatile boolean finishesWrites;
  private volatile boolean releasesHeldRecords;
  private final DagProgram program;
  private final BoundedDefinition boundedDefinition;
  private BoundedExecution boundedExecution;
  private RunObserver runObserver;

  void observeWith(RunObserver observer) {
    runObserver = observer;
    for (var node : compiledDagWithoutSource.getNodes()) {
      node.getNodeContent().setRunObserver(observer);
    }
  }

  private final List<Node<OperatorCommand>> windowedNodes;
  private final boolean hasWindowedNodes;
  private final List<Node<OperatorCommand>> endOfInputNodes;
  private final Map<String, String> endOfInputUpstreams;
  // In topological order
  private final List<RecordHolder> recordHolders;
  private final boolean hasKeyedStatefulNodes;
  private final ReentrantLock pipelineLock;
  private final AtomicBoolean terminated = new AtomicBoolean(false);
  private final Object commandLifecycleLock = new Object();
  // Written under commandLifecycleLock, before any command is closed; volatile so that a run can
  // read it without waiting for the closes.
  private volatile boolean commandsClosed;
  private final Set<String> nodesClosedByTerminate = new HashSet<>();
  // Set once, when termination starts; a sink initialized from then on is prepared at once.
  private final AtomicReference<Instant> terminationDeadline = new AtomicReference<>();
  private final CountDownLatch terminationFinished = new CountDownLatch(1);
  // The sink write under way. A keyed-stateful DAG has at most one, by the pipeline lock's holder.
  private volatile SinkWrite sinkWrite;
  // The sink write termination stopped waiting for: its run ends as soon as it returns.
  private volatile SinkWrite abandonedSinkWrite;
  // By sink: records released at the end that it did not deliver, which no source hears about
  private final Map<String, Long> undeliveredAtTheEnd = new ConcurrentHashMap<>();

  private volatile ScheduledExecutorService flushScheduler;
  private volatile ScheduledFuture<?> flushTask;
  private volatile String flushCallingUser;

  public NoSourceDagRunner(
      @NonNull List<Edge> edgesFromSource,
      Dag<OperatorCommand> compiledDagWithoutSource,
      MetricClientProvider metricClientProvider,
      DagRunCounters counters,
      boolean useDlq) {
    this(null, edgesFromSource, compiledDagWithoutSource, metricClientProvider, counters, useDlq);
  }

  NoSourceDagRunner(
      DagProgram program,
      List<Edge> edgesFromSource,
      Dag<OperatorCommand> compiledDagWithoutSource,
      MetricClientProvider metricClientProvider,
      DagRunCounters counters,
      boolean useDlq) {
    this(
        edgesFromSource,
        compiledDagWithoutSource,
        metricClientProvider,
        counters,
        useDlq,
        null,
        new ReentrantLock(),
        program);
  }

  NoSourceDagRunner(
      List<Edge> edgesFromSource,
      Dag<OperatorCommand> compiledDagWithoutSource,
      MetricClientProvider metricClientProvider,
      DagRunCounters counters,
      boolean useDlq,
      BoundedDefinition boundedDefinition) {
    this(
        edgesFromSource,
        compiledDagWithoutSource,
        metricClientProvider,
        counters,
        useDlq,
        boundedDefinition,
        new ReentrantLock());
  }

  /** Takes the pipeline lock, so a test can observe when it is taken and released. */
  NoSourceDagRunner(
      List<Edge> edgesFromSource,
      Dag<OperatorCommand> compiledDagWithoutSource,
      MetricClientProvider metricClientProvider,
      DagRunCounters counters,
      boolean useDlq,
      BoundedDefinition boundedDefinition,
      ReentrantLock pipelineLock) {
    this(
        edgesFromSource,
        compiledDagWithoutSource,
        metricClientProvider,
        counters,
        useDlq,
        boundedDefinition,
        pipelineLock,
        null);
  }

  private NoSourceDagRunner(
      List<Edge> edgesFromSource,
      Dag<OperatorCommand> compiledDagWithoutSource,
      MetricClientProvider metricClientProvider,
      DagRunCounters counters,
      boolean useDlq,
      BoundedDefinition boundedDefinition,
      ReentrantLock pipelineLock,
      DagProgram program) {
    this.program = program;
    this.edgesFromSource = edgesFromSource;
    this.compiledDagWithoutSource = compiledDagWithoutSource;
    this.notMatchedFilterNodeIds =
        compiledDagWithoutSource.getNodes().stream()
            .filter(node -> AssertionCommand.isNotMatchedFilter(node.getNodeContent()))
            .map(Node::getId)
            .collect(Collectors.toUnmodifiableSet());
    this.metricClientProvider = metricClientProvider;
    this.counters = counters;
    this.useDlq = useDlq;
    this.boundedDefinition = boundedDefinition;
    this.pipelineLock = pipelineLock;
    this.windowedNodes =
        compiledDagWithoutSource.getNodes().stream()
            .filter(n -> n.getNodeContent() instanceof WindowFlushable)
            .toList();
    this.hasWindowedNodes = !windowedNodes.isEmpty();
    this.hasKeyedStatefulNodes =
        compiledDagWithoutSource.getNodes().stream()
            .anyMatch(n -> n.getNodeContent() instanceof KeyedStatefulCommand);
    this.endOfInputNodes =
        topologicalOrder(compiledDagWithoutSource).stream()
            .filter(n -> n.getNodeContent() instanceof EndOfInputFlushable)
            .toList();
    this.recordHolders =
        endOfInputNodes.stream()
            .map(Node::getNodeContent)
            .filter(RecordHolder.class::isInstance)
            .map(RecordHolder.class::cast)
            .toList();
    this.endOfInputUpstreams = new HashMap<>();
    for (Node<OperatorCommand> node : endOfInputNodes) {
      endOfInputUpstreams.put(node.getId(), firstUpstream(node.getId()));
    }
  }

  public DagResult run(
      List<RecordFleakData> events, String callingUser, NoSourceDagRunner.DagRunConfig runConfig) {
    return run(events, callingUser, runConfig, false);
  }

  /**
   * Runs each complete binding once, in authored node order, then flushes stateful operators once.
   * The caller must subsequently call disposeBounded, including when this method throws.
   */
  public BoundedRunResult runBounded(
      List<BoundInput> inputs,
      String callingUser,
      ExecutionObserver observer,
      ExecutionControl control) {
    pipelineLock.lock();
    try {
      Preconditions.checkState(
          boundedDefinition != null, "Runner was not prepared for bounded execution");
      Preconditions.checkState(
          boundedExecution == null && !terminated.get(), "Bounded runner is single-use");
      Map<String, BoundInput> bindings = validateBindings(inputs);
      boundedExecution = new BoundedExecution(boundedDefinition, observer, control);
      for (var node : compiledDagWithoutSource.getNodes()) {
        if (!boundedDefinition.boundaries().containsKey(node.getId())) {
          node.getNodeContent().setExecutionHooks(boundedExecution.hooks(node.getId()));
        }
      }
      for (var node : compiledDagWithoutSource.getNodes()) {
        if (!boundedDefinition.boundaries().containsKey(node.getId())) {
          initializeBoundedCommand(node.getId(), node.getNodeContent(), boundedExecution);
        }
      }
      RunContext context =
          RunContext.builder()
              .callingUser(callingUser)
              .callingUserTag(getCallingUserTagAndEventTags(callingUser, null))
              .metricClientProvider(metricClientProvider)
              .runConfig(FLUSH_RUN_CONFIG)
              .bounded(boundedExecution)
              .build();
      for (var node : compiledDagWithoutSource.getNodes()) {
        BoundInput input = bindings.get(node.getId());
        if (input == null) continue;
        boundedExecution.checkpoint();
        context.bindingId = input.bindingId();
        if (input.side() == Side.OUTPUT) {
          Invocation invocation =
              boundedExecution.start(input.nodeId(), null, Phase.PROCESS, input.bindingId());
          boundedExecution.records(invocation, Side.OUTPUT, input.records());
          boundedExecution.finish(invocation, 0, input.records().size(), true);
          routeToDownstream(
              input.nodeId(),
              node.getNodeContent().commandName(),
              input.records(),
              compiledDagWithoutSource.downstreamEdges(input.nodeId()),
              context);
        } else {
          processBoundedEvent(input.nodeId(), null, input.records(), context);
        }
      }
      context.bindingId = null;
      flushEndOfInputNodes(context);
      boundedExecution.checkpoint();
      return boundedExecution.summary();
    } finally {
      pipelineLock.unlock();
    }
  }

  private Map<String, BoundInput> validateBindings(List<BoundInput> inputs) {
    Map<String, BoundInput> bindings = new HashMap<>();
    for (BoundInput input : inputs) {
      compiledDagWithoutSource.lookupNode(input.nodeId());
      Preconditions.checkArgument(
          bindings.putIfAbsent(input.nodeId(), input) == null,
          "Duplicate node binding: %s",
          input.nodeId());
      Preconditions.checkArgument(
          compiledDagWithoutSource.upstreamEdges(input.nodeId()).isEmpty(),
          "Bound input must replace all upstream edges: %s",
          input.nodeId());
      Preconditions.checkArgument(
          !notMatchedFilterNodeIds.contains(input.nodeId()),
          "A not-matched filter keeps only what its sibling filters do not; bind its upstream"
              + " node instead: %s",
          input.nodeId());
      boolean source =
          boundedDefinition.boundaries().get(input.nodeId())
              == BoundedDefinition.BoundaryRole.SOURCE_OUTPUT;
      Preconditions.checkArgument(
          source == (input.side() == Side.OUTPUT),
          "Only a source boundary accepts OUTPUT binding: %s",
          input.nodeId());
    }
    for (var entry : compiledDagWithoutSource.getEntryNodes()) {
      Preconditions.checkArgument(
          bindings.containsKey(entry.getId()), "Missing entry binding: %s", entry.getId());
    }
    return bindings;
  }

  /** Releases resources without repeating end-of-input; abort never flushes pending user data. */
  public void disposeBounded(CompletionDisposition disposition) {
    Preconditions.checkState(
        boundedDefinition != null, "Runner was not prepared for bounded execution");
    pipelineLock.lock();
    try {
      if (!terminated.compareAndSet(false, true)) return;
      RuntimeException observationFailure = null;
      for (var node : compiledDagWithoutSource.getNodes()) {
        OperatorCommand command = node.getNodeContent();
        if (!command.isInitialized()) continue;
        Invocation invocation = null;
        Invocation previous = null;
        try {
          if (boundedExecution != null) {
            invocation = boundedExecution.start(node.getId(), null, Phase.DISPOSE, null);
            previous = boundedExecution.enter(invocation);
          }
        } catch (RuntimeException failure) {
          observationFailure = failure;
        }
        try {
          if (disposition == CompletionDisposition.ABORTED) command.abort();
          else command.terminate();
          if (invocation != null) boundedExecution.finish(invocation, 0, 0, true);
        } catch (Exception failure) {
          if (invocation != null) {
            try {
              boundedExecution.failed(invocation, failure);
              boundedExecution.finish(invocation, 0, 0, false);
            } catch (RuntimeException publicationFailure) {
              publicationFailure.addSuppressed(failure);
              observationFailure = publicationFailure;
            }
          } else if (observationFailure != null) {
            observationFailure.addSuppressed(failure);
          } else {
            observationFailure = new IllegalStateException("Bounded cleanup failed", failure);
          }
        } finally {
          if (boundedExecution != null) boundedExecution.restore(previous);
        }
      }
      if (observationFailure != null) throw observationFailure;
    } finally {
      pipelineLock.unlock();
    }
  }

  /**
   * Runs {@code events} through the DAG. With {@code endOfInput}, the input is declared finished
   * after these events: every {@link EndOfInputFlushable} node then emits its pending output into
   * the returned result.
   */
  public DagResult run(
      List<RecordFleakData> events,
      String callingUser,
      NoSourceDagRunner.DagRunConfig runConfig,
      boolean endOfInput) {
    return lockedRun(events, callingUser, runConfig, true, endOfInput);
  }

  /**
   * Declares end of input without new events, for a caller that fed its input over several {@link
   * #run} calls: only the {@link EndOfInputFlushable} nodes' pending output is emitted.
   */
  public DagResult finishInput(String callingUser, NoSourceDagRunner.DagRunConfig runConfig) {
    if (endOfInputNodes.stream().noneMatch(n -> n.getNodeContent().isInitialized())) {
      return new DagResult();
    }
    return lockedRun(List.of(), callingUser, runConfig, false, true);
  }

  /** Lets sinks return before delivery is confirmed; the source must call the barrier below. */
  public void deferDeliveryConfirmation() {
    attributesWrites = useDlq;
    for (Node<OperatorCommand> node : compiledDagWithoutSource.getNodes()) {
      if (node.getNodeContent() instanceof CommitBarrierSink sink) {
        sink.deferDeliveryConfirmation();
      }
    }
  }

  /**
   * With a DLQ and a node that can hold records, reports rejected writes to the source, traced to
   * the record it handed over where the nodes in between allow. Changes nothing otherwise.
   */
  public void reportRejectionsOfHeldRecords() {
    attributesWrites = useDlq && !recordHolders.isEmpty();
    tracesRecords = attributesWrites;
  }

  public void awaitDeliveryConfirmation() {
    forEachInitializedBarrierSink(CommitBarrierSink::awaitDeliveryConfirmation);
  }

  public DeliveryCheck markDelivery() {
    List<DeliveryCheck> checks = new ArrayList<>();
    forEachInitializedBarrierSink(sink -> checks.add(sink.markDelivery()));
    return DeliveryCheck.allOf(checks);
  }

  /** As {@link #markDelivery}, but not delivered while a node holds a record of {@code inputs}. */
  public DeliveryCheck markHandled(Collection<List<RecordFleakData>> inputs) {
    DeliveryCheck written = markDelivery();
    Set<List<RecordFleakData>> held = heldInputs();
    // Weak keys compare by identity, and the nodes keep what they hold
    Set<List<RecordFleakData>> heldOfInputs =
        Collections.newSetFromMap(new MapMaker().weakKeys().makeMap());
    inputs.stream().filter(held::contains).forEach(heldOfInputs::add);
    return heldOfInputs.isEmpty() ? written : new HandledCheck(heldOfInputs, written);
  }

  private Set<List<RecordFleakData>> heldInputs() {
    Set<List<RecordFleakData>> held = Collections.newSetFromMap(new IdentityHashMap<>());
    if (!attributesWrites) {
      return held;
    }
    pipelineLock.lock();
    try {
      for (RecordHolder holder : recordHolders) {
        if (((OperatorCommand) holder).isInitialized()) {
          holder.heldInputs().forEach(input -> held.add(asFetched(input)));
        }
      }
    } finally {
      pipelineLock.unlock();
    }
    return held;
  }

  /** Delivered once the held records were released and what the sinks got by then is delivered. */
  private final class HandledCheck implements DeliveryCheck {
    private final Set<List<RecordFleakData>> held;
    private DeliveryCheck written;
    private boolean released;

    HandledCheck(Set<List<RecordFleakData>> held, DeliveryCheck written) {
      this.held = held;
      this.written = written;
    }

    @Override
    public boolean isDelivered() {
      if (!released) {
        // Records are released under the lock, so none is on its way to a sink once it is free. The
        // last release can block on a sink, which must not hold up a source that is stopped
        if (releasesHeldRecords
            || heldInputs().stream().anyMatch(held::contains)
            || terminationDeadline.get() != null) {
          return false;
        }
        written = markDelivery();
        released = true;
      }
      return written.isDelivered();
    }

    @Override
    public void awaitDelivered() throws Exception {
      if (!isDelivered() && !released) {
        throw new DeliveryNotConfirmedException(
            "pipeline", new IllegalStateException("A node still holds records"));
      }
      written.awaitDelivered();
    }
  }

  /**
   * The inputs of {@link #run} a sink rejected a record of after the run returned. Complete for
   * every run so far once {@link #awaitDeliveryConfirmation} has returned or the check from {@link
   * #markDelivery} reports them delivered. Fails once the commands are closed, since a closed sink
   * no longer reports what it rejected.
   */
  public List<SourceEventAcceptor.RejectedInput> takeRejectedInputs() {
    // Checked first, so what is not returned can still be taken without the check
    failIfTheSinksAreClosed();
    List<SourceEventAcceptor.RejectedInput> rejected = takeKnownRejectedInputs();
    if (commandsClosed) {
      earlierRejections.addAll(rejected);
      failIfTheSinksAreClosed();
    }
    return rejected;
  }

  /**
   * As {@link #takeRejectedInputs}, but what is known so far, also once the commands are closed.
   */
  public List<SourceEventAcceptor.RejectedInput> takeKnownRejectedInputs() {
    List<SourceEventAcceptor.RejectedInput> rejected = new ArrayList<>();
    SourceEventAcceptor.RejectedInput earlier;
    while ((earlier = earlierRejections.poll()) != null) {
      rejected.add(earlier);
    }
    for (Node<OperatorCommand> node : compiledDagWithoutSource.getNodes()) {
      OperatorCommand command = node.getNodeContent();
      if (command instanceof CommitBarrierSink sink && command.isInitialized()) {
        addRejected(node.getId(), sink.takeRejectedWrites(), rejected);
      }
    }
    return rejected;
  }

  /** For a source that never commits, once the commands are closed: every rejection not taken. */
  public List<SourceEventAcceptor.RejectedInput> takeLastRejectedInputs() {
    List<SourceEventAcceptor.RejectedInput> rejected = takeKnownRejectedInputs();
    SourceEventAcceptor.RejectedInput last;
    while ((last = lastRejections.poll()) != null) {
      rejected.add(last);
    }
    for (Node<OperatorCommand> node : compiledDagWithoutSource.getNodes()) {
      if (node.getNodeContent() instanceof CommitBarrierSink sink) {
        addRejected(node.getId(), sink.takeLastRejectedWrites(), rejected);
      }
    }
    return rejected;
  }

  private void addRejected(
      String nodeId,
      List<CommitBarrierSink.RejectedWrite> writes,
      List<SourceEventAcceptor.RejectedInput> rejected) {
    for (CommitBarrierSink.RejectedWrite write : writes) {
      rejected.add(
          new SourceEventAcceptor.RejectedInput(
              asFetched(write.input()),
              originOf(write.written()).fetched(),
              nodeId,
              write.errorMessage()));
    }
  }

  private void failIfTheSinksAreClosed() {
    if (!commandsClosed) {
      return;
    }
    for (Node<OperatorCommand> node : compiledDagWithoutSource.getNodes()) {
      if (node.getNodeContent() instanceof CommitBarrierSink) {
        throw new DeliveryNotConfirmedException(
            node.getId(), new IllegalStateException("The sink was closed"));
      }
    }
  }

  /**
   * Starts releasing what the nodes hold and sending what the sinks hold, and returns at once. A
   * destination that is down does not hold up the caller; {@link #terminate} waits for a write
   * still under way.
   *
   * @return done once every sink has delivered or rejected its writes, and failed when one did not
   */
  public Future<?> finishWrites(String callingUser) {
    finishesWrites = true;
    releasesHeldRecords = true;
    return awaitOnItsOwnThread(
        () -> {
          try {
            releaseHeldRecords(callingUser);
          } finally {
            releasesHeldRecords = false;
          }
        },
        sink -> true);
  }

  private FutureTask<Void> awaitOnItsOwnThread(
      Runnable before, Predicate<CommitBarrierSink> awaited) {
    FutureTask<Void> writes =
        new FutureTask<>(
            () -> {
              before.run();
              awaitSinks(awaited);
              return null;
            });
    Thread.ofPlatform().daemon().name("pipeline-last-writes").start(writes);
    return writes;
  }

  /** Waits for the sinks side by side, so one whose destination is down does not hold up others. */
  private void awaitSinks(Predicate<CommitBarrierSink> awaited) throws Exception {
    List<FutureTask<Void>> waits = new ArrayList<>();
    for (Node<OperatorCommand> node : compiledDagWithoutSource.getNodes()) {
      if (node.getNodeContent() instanceof CommitBarrierSink sink
          && node.getNodeContent().isInitialized()
          && awaited.test(sink)) {
        FutureTask<Void> wait =
            new FutureTask<>(
                () -> {
                  sink.markDelivery().awaitDelivered();
                  return null;
                });
        waits.add(wait);
        Thread.ofPlatform().daemon().name("last-writes-" + node.getId()).start(wait);
      }
    }
    Exception failure = null;
    for (FutureTask<Void> wait : waits) {
      try {
        wait.get();
      } catch (ExecutionException e) {
        if (failure == null) failure = e;
        else failure.addSuppressed(e);
      }
    }
    if (failure != null) throw failure;
  }

  /**
   * The input a released record is written in the name of. Sinks tell the write in progress from
   * earlier ones by the identity of its input, so each release needs a list of its own.
   */
  private static final class ReleasedInput extends AbstractList<RecordFleakData> {
    private final List<RecordFleakData> fetched;

    ReleasedInput(List<RecordFleakData> fetched) {
      this.fetched = fetched;
    }

    @Override
    public RecordFleakData get(int index) {
      return fetched.get(index);
    }

    @Override
    public int size() {
      return fetched.size();
    }
  }

  /** The list the source handed over, also when the write was for a released record. */
  private static List<RecordFleakData> asFetched(List<RecordFleakData> input) {
    return input instanceof ReleasedInput released ? released.fetched : input;
  }

  /** The record the source handed over that another was made from, and whether a node held it. */
  private record Origin(RecordFleakData fetched, boolean wasHeld) {}

  /** As {@link Origin}. Weak, as a record can be a part of the one it was made from. */
  private record MadeFrom(WeakReference<RecordFleakData> fetched, boolean wasHeld) {
    MadeFrom mergedWith(MadeFrom other) {
      // A record made from two, such as a constant, is traced to neither
      return new MadeFrom(
          fetched.get() == other.fetched.get() ? fetched : new WeakReference<>(null),
          wasHeld || other.wasHeld);
    }
  }

  /** Itself for a record that is not traced. */
  private Origin originOf(RecordFleakData written) {
    RecordFleakData earlier = written;
    boolean wasHeld = false;
    while (true) {
      MadeFrom madeFrom = madeFromByRecord.get(earlier);
      if (madeFrom != null) {
        return new Origin(
            Objects.requireNonNullElse(madeFrom.fetched().get(), written),
            wasHeld || madeFrom.wasHeld());
      }
      RecordHolder.Origin released = null;
      for (int index = 0; released == null && index < recordHolders.size(); index++) {
        released = recordHolders.get(index).originOf(earlier);
      }
      if (released == null) {
        return new Origin(earlier, wasHeld);
      }
      // Always older than the record released for it, so this ends
      earlier = released.held();
      wasHeld = true;
    }
  }

  private void noteOrigins(List<RecordFleakData> inputs, ScalarCommand.ProcessResult result) {
    int[] counts = result.getOutputCountsByInput();
    if (!tracesRecords
        || counts == null
        || counts.length != inputs.size()
        || IntStream.of(counts).sum() != result.getOutput().size()) {
      return;
    }
    Iterator<RecordFleakData> outputs = result.getOutput().iterator();
    for (int index = 0; index < counts.length; index++) {
      RecordFleakData input = inputs.get(index);
      MadeFrom madeFrom = null;
      for (int made = 0; made < counts[index]; made++) {
        RecordFleakData output = outputs.next();
        if (output == input) {
          continue;
        }
        if (madeFrom == null) {
          Origin origin = originOf(input);
          madeFrom = new MadeFrom(new WeakReference<>(origin.fetched()), origin.wasHeld());
        }
        madeFromByRecord.merge(output, madeFrom, MadeFrom::mergedWith);
      }
    }
  }

  /**
   * Reports to the source the records that a node held and that then failed for what they hold, so
   * that they do not fail the input that released them. Returns the other failures.
   */
  private List<ErrorOutput> reportHeldFailures(
      String nodeId,
      String upstreamNodeId,
      String commandName,
      List<ErrorOutput> failures,
      RunContext runContext) {
    if (!tracesRecords
        || failures.isEmpty()
        || runContext.input == null
        || terminationDeadline.get() != null) {
      return failures;
    }
    List<ErrorOutput> held = new ArrayList<>();
    List<ErrorOutput> others = new ArrayList<>();
    for (ErrorOutput failure : failures) {
      Origin origin = originOf(failure.inputEvent());
      if (failure.destinationFailure() || !origin.wasHeld()) {
        others.add(failure);
        continue;
      }
      held.add(failure);
      earlierRejections.add(
          new SourceEventAcceptor.RejectedInput(
              asFetched(runContext.input), origin.fetched(), nodeId, failure.errorMessage()));
    }
    // Counted as any failure, but not as one of this run
    new DagResult()
        .handleNodeResult(
            runContext.callingUserTag,
            nodeId,
            upstreamNodeId,
            commandName,
            runContext.runConfig,
            List.of(),
            held,
            counters);
    return others;
  }

  /** Compared by identity, so not a record. */
  @RequiredArgsConstructor
  private static final class SinkWrite {
    final String nodeId;
    final long records;
  }

  /** Whether a node can hold records whose rejection is traced to the input they came from. */
  public boolean holdsRecords() {
    return attributesWrites && !recordHolders.isEmpty();
  }

  /**
   * Releases what the nodes still hold at the end of the input. {@link #terminate} would too, but
   * too late for a record its sink rejects to be dead-lettered.
   */
  private void releaseHeldRecords(String callingUser) {
    if (endOfInputNodes.isEmpty()) {
      return;
    }
    pipelineLock.lock();
    try {
      // Once terminated, the final flush releases them
      if (terminated.get()) {
        return;
      }
      flushCallingUser = callingUser;
      flushEachReportingLoss(endOfInputNodes, END_OF_INPUT_FLUSH, "Flush at end of input");
    } catch (PipelineTerminatedException e) {
      log.debug("pipeline terminated while its held records were released", e);
    } finally {
      pipelineLock.unlock();
    }
  }

  /**
   * Fails when the sinks took records they neither delivered nor reported to the source. Called
   * once the commands are closed, which ends every write.
   */
  public void checkLastWrites() {
    Map<String, Long> undelivered = new LinkedHashMap<>();
    for (Node<OperatorCommand> node : compiledDagWithoutSource.getNodes()) {
      long records = undeliveredAtTheEnd.getOrDefault(node.getId(), 0L);
      if (node.getNodeContent() instanceof CommitBarrierSink sink) {
        // The final flush can have reported some of them as well
        records = Math.max(records, sink.undeliveredWrites());
      }
      records +=
          Stream.concat(earlierRejections.stream(), lastRejections.stream())
              .filter(rejected -> rejected.nodeId().equals(node.getId()))
              .count();
      if (records > 0) {
        undelivered.put(node.getId() + " (" + node.getNodeContent().commandName() + ")", records);
      }
    }
    if (!undelivered.isEmpty()) {
      throw new RecordsNotDeliveredException(undelivered);
    }
  }

  private interface BarrierSinkAction {
    void apply(CommitBarrierSink sink) throws Exception;
  }

  /**
   * Fails once the commands are closed: a closed sink no longer tracks what it was given, so it
   * would confirm records it gave up on. Checked after the action, since closing sets the flag
   * before it closes any sink.
   */
  private void forEachInitializedBarrierSink(BarrierSinkAction action) {
    for (Node<OperatorCommand> node : compiledDagWithoutSource.getNodes()) {
      OperatorCommand command = node.getNodeContent();
      if (!(command instanceof CommitBarrierSink sink)) {
        continue;
      }
      if (command.isInitialized()) {
        try {
          action.apply(sink);
        } catch (Exception e) {
          throw new DeliveryNotConfirmedException(node.getId(), e);
        }
      }
      if (commandsClosed) {
        throw new DeliveryNotConfirmedException(
            node.getId(), new IllegalStateException("The sink was closed"));
      }
    }
  }

  private DagResult lockedRun(
      List<RecordFleakData> events,
      String callingUser,
      NoSourceDagRunner.DagRunConfig runConfig,
      boolean routeInput,
      boolean endOfInput) {
    Preconditions.checkState(boundedDefinition == null, "Use runBounded for this runner");
    // Any keyed-stateful node (windowed aggregation, throttle, sample) holds non-thread-safe
    // per-key
    // state, so take the lock to serialize run() against the flush thread and any concurrent run()
    // caller. Stateless pipelines skip the lock entirely (zero overhead, single-threaded).
    if (!hasKeyedStatefulNodes) {
      return doRun(events, callingUser, runConfig, routeInput, endOfInput);
    }
    pipelineLock.lock();
    try {
      // The abandoned writer released the lock while termination works without it
      if (abandonedSinkWrite != null) {
        throw new PipelineTerminatedException("Pipeline is terminated");
      }
      return doRun(events, callingUser, runConfig, routeInput, endOfInput);
    } finally {
      pipelineLock.unlock();
    }
  }

  private DagResult doRun(
      List<RecordFleakData> events,
      String callingUser,
      NoSourceDagRunner.DagRunConfig runConfig,
      boolean routeInput,
      boolean endOfInput) {

    // Initialize all commands once at the start of the run
    initializeAllCommands();
    flushCallingUser = callingUser;

    // make sure all edges are from the same source
    var sourceNodeIds = edgesFromSource.stream().map(Edge::getFrom).distinct().toList();
    Preconditions.checkArgument(
        sourceNodeIds.size() == 1,
        String.format(
            "Only single source DAG is supported but found %d sources", sourceNodeIds.size()));
    var sourceNodeId = sourceNodeIds.getFirst();
    String commandName = "source_node";

    Map<String, String> tags =
        getCallingUserTagAndEventTags(callingUser, events.isEmpty() ? null : events.getFirst());

    counters.increaseInputEventCounter(events.size(), tags);
    counters.startStopWatch();
    MDC.put("callingUser", callingUser);
    log.debug("events {}", events.size());

    DagResult dagResult = new DagResult();
    dagResult.setSourceNodeId(sourceNodeId);
    OutputSourceTracker sourceTracker =
        runConfig != null && runConfig.includeOutputByStep()
            ? new OutputSourceTracker(sourceNodeId, routeInput ? events : List.of())
            : null;
    RunContext runContext =
        RunContext.builder()
            .callingUser(callingUser)
            .callingUserTag(tags)
            .dagResult(dagResult)
            .metricClientProvider(metricClientProvider)
            .runConfig(runConfig)
            .sourceTracker(sourceTracker)
            .input(routeInput ? events : null)
            .build();
    try {
      if (routeInput) {
        routeToDownstream(sourceNodeId, commandName, events, edgesFromSource, runContext);
      }
      if (endOfInput) {
        flushEndOfInputNodes(runContext);
      }
    } finally {
      counters.stopStopWatch(tags);
      MDC.clear();
    }
    dagResult.consolidateSinkResult(); // merge all sinkResults and put them into outputEvents
    if (sourceTracker != null) {
      dagResult.setOutputSources(sourceTracker.outputSources(dagResult.getOutputByStep()));
    }
    if (log.isDebugEnabled() && MapUtils.isNotEmpty(dagResult.getErrorByStep())) {
      log.debug("failed to process events: {}", toJsonString(dagResult.errorByStep));
    }
    // Once termination starts, sinks give up on writes they would otherwise retry, and a stateless
    // run, which takes no lock, may find its commands closed mid-run. Records that failed then
    // were not processed: the source must read them again rather than commit or dead-letter them.
    if (dagResult.hasFailure() && terminationDeadline.get() != null) {
      throw new PipelineTerminatedException(
          "Pipeline terminated while node "
              + dagResult.getFirstFailure().nodeId()
              + " was processing records");
    }
    // Per-node failures are isolated during the traversal (siblings still run). When DLQ is enabled
    // we surface them here, after every branch has run, so the source persists the whole raw record
    // to the DLQ (at-least-once). Without DLQ the failures are counted and dropped (at-most-once).
    if (useDlq && dagResult.hasFailure()) {
      DagResult.NodeFailure failure = dagResult.getFirstFailure();
      throw new NodeExecutionException(
          failure.nodeId(),
          failure.commandName(),
          failure.errorMessage(),
          new IllegalArgumentException(failure.errorMessage()),
          dagResult.identifiedFailures());
    }
    return dagResult;
  }

  /**
   * Routes a node's output downstream. A record released from an earlier input is routed on its own
   * and in that input's name, so its failure is not this input's.
   */
  private void routeOutput(
      String nodeId,
      OperatorCommand command,
      List<RecordFleakData> output,
      List<Edge> outgoingEdges,
      RunContext runContext) {
    if (!attributesWrites || !(command instanceof RecordHolder holder)) {
      routeToDownstream(nodeId, command.commandName(), output, outgoingEdges, runContext);
      return;
    }
    List<RecordFleakData> ofThisInput = new ArrayList<>();
    for (RecordFleakData released : output) {
      RecordHolder.Origin origin = holder.originOf(released);
      if (origin == null || origin.input() == runContext.input) {
        ofThisInput.add(released);
        continue;
      }
      RunContext originContext =
          runContext.toBuilder()
              .input(new ReleasedInput(asFetched(origin.input())))
              .dagResult(new DagResult())
              .sinkInputsByNodeId(new HashMap<>())
              .build();
      routeToDownstream(
          nodeId, command.commandName(), List.of(released), outgoingEdges, originContext);
      DagResult.NodeFailure failure = originContext.dagResult.getFirstFailure();
      if (failure == null) {
        continue;
      }
      SourceEventAcceptor.RejectedInput rejected =
          new SourceEventAcceptor.RejectedInput(
              asFetched(origin.input()),
              originOf(released).fetched(),
              failure.nodeId(),
              failure.errorMessage());
      if (terminationDeadline.get() == null) {
        earlierRejections.add(rejected);
        continue;
      }
      runContext.dagResult.recordUnidentifiedFailure(
          failure.nodeId(), failure.commandName(), failure.errorMessage(), 1);
      Map<String, Long> undelivered = originContext.dagResult.getUndeliveredRecordsByNode();
      if (undelivered.isEmpty()) {
        lastRejections.add(rejected);
      } else {
        undelivered.forEach(runContext.dagResult::recordUndelivered);
      }
    }
    if (!ofThisInput.isEmpty() || output.isEmpty()) {
      routeToDownstream(nodeId, command.commandName(), ofThisInput, outgoingEdges, runContext);
    }
  }

  void routeToDownstream(
      String currentNodeId,
      String commandName,
      List<RecordFleakData> events,
      List<Edge> outgoingEdges,
      RunContext runContext) {
    if (CollectionUtils.isEmpty(outgoingEdges)) {
      if (runContext.bounded != null) return;
      List<RecordFleakData> currentNodeOutput =
          runContext.dagResult.outputEvents.computeIfAbsent(currentNodeId, k -> new ArrayList<>());
      currentNodeOutput.addAll(events);
      Map<String, String> tags = new HashMap<>(runContext.callingUserTag);
      tags.put(METRIC_TAG_NODE_ID, currentNodeId);
      tags.put(METRIC_TAG_COMMAND_NAME, commandName);
      counters.increaseOutputEventCounter(events.size(), tags);
      return;
    }
    // Resolve the generated route before visiting children. Keep the same stack depth in both
    // modes.
    int[] route = program == null ? null : program.dispatch(currentNodeId);
    int notMatchedIndex = -1;
    if (!notMatchedFilterNodeIds.isEmpty()) {
      for (int index = 0; index < outgoingEdges.size(); index++) {
        if (notMatchedFilterNodeIds.contains(outgoingEdges.get(index).getTo())) {
          notMatchedIndex = index;
        }
      }
    }
    if (notMatchedIndex < 0) {
      for (int index = 0; index < outgoingEdges.size(); index++) {
        routeToChild(
            currentNodeId, events, outgoingEdges.get(index), target(route, index), runContext);
      }
      return;
    }
    Set<RecordFleakData> keptBySiblingFilters = Collections.newSetFromMap(new IdentityHashMap<>());
    for (int index = 0; index < outgoingEdges.size(); index++) {
      if (index == notMatchedIndex) continue;
      Edge edge = outgoingEdges.get(index);
      List<RecordFleakData> keptOrFailed =
          routeToChild(currentNodeId, events, edge, target(route, index), runContext);
      if (AssertionCommand.isExpressionFilter(lookupCommand(edge.getTo()))) {
        keptBySiblingFilters.addAll(keptOrFailed);
      }
    }
    List<RecordFleakData> notMatched =
        events.stream().filter(event -> !keptBySiblingFilters.contains(event)).toList();
    routeToChild(
        currentNodeId,
        notMatched,
        outgoingEdges.get(notMatchedIndex),
        target(route, notMatchedIndex),
        runContext);
  }

  private DagProgram.Target target(int[] route, int edgeIndex) {
    return route == null ? null : program.targets().get(route[edgeIndex]);
  }

  private OperatorCommand lookupCommand(String nodeId) {
    return compiledDagWithoutSource.lookupNode(nodeId).getNodeContent();
  }

  /**
   * Returns the events the child kept or failed on; when the child failed as a whole, every event,
   * since it is unknown which of them it would have kept.
   */
  private List<RecordFleakData> routeToChild(
      String currentNodeId,
      List<RecordFleakData> events,
      Edge edge,
      DagProgram.Target target,
      RunContext runContext) {
    if (runContext.bounded != null) runContext.bounded.checkpoint();
    // Failure isolation: a node failure aborts only its own subtree; sibling branches still run.
    // Recorded failures may trigger the DLQ once the whole run finishes (see run()).
    // Data isolation relies on the command contract (no in-place mutation of input records), so
    // fan-out branches safely share the same event objects with no per-branch copy.
    try {
      return processEvent(edge.getTo(), target, currentNodeId, events, runContext);
    } catch (NodeExecutionException nee) {
      if (runContext.bounded != null) throw nee;
      RunObserver.observe(runObserver, RunObserver::gap);
      runContext.dagResult.recordUnidentifiedFailure(
          nee.getNodeId(), nee.getCommandName(), nee.getMessage(), events.size());
      if (lookupCommand(nee.getNodeId()) instanceof ScalarSinkCommand) {
        runContext.dagResult.recordUndelivered(nee.getNodeId(), events.size());
      }
      Map<String, String> tags = new HashMap<>(runContext.callingUserTag);
      tags.put(METRIC_TAG_NODE_ID, nee.getNodeId());
      tags.put(METRIC_TAG_COMMAND_NAME, nee.getCommandName());
      counters.increaseErrorEventCounter(events.size(), tags);
      recordProcessingErrorSample(
          compiledDagWithoutSource.lookupNode(nee.getNodeId()).getNodeContent(), nee.getMessage());
      log.debug("node {} failed; isolating branch", nee.getNodeId(), nee);
      return events;
    }
  }

  private static List<RecordFleakData> keptOrFailed(
      List<RecordFleakData> output, List<ErrorOutput> failureEvents) {
    if (failureEvents.isEmpty()) return output;
    List<RecordFleakData> keptOrFailed = new ArrayList<>(output);
    failureEvents.forEach(failure -> keptOrFailed.add(failure.inputEvent()));
    return keptOrFailed;
  }

  private void recordProcessingErrorSample(OperatorCommand command, String errorMessage) {
    if (!(command instanceof ScalarSinkCommand)) {
      counters.recordProcessingErrorSample(errorMessage);
    }
  }

  private List<RecordFleakData> processEvent(
      String currentNodeId,
      DagProgram.Target target,
      String upstreamNodeId,
      List<RecordFleakData> events,
      RunContext runContext) {
    if (runContext.bounded != null) {
      return processBoundedEvent(currentNodeId, upstreamNodeId, events, runContext);
    }
    var compiledNode =
        target == null ? compiledDagWithoutSource.lookupNode(currentNodeId) : target.node();
    OperatorCommand command = compiledNode.getNodeContent();
    List<Edge> downstreamEdges =
        target == null
            ? compiledDagWithoutSource.downstreamEdges(currentNodeId)
            : target.outgoing();

    try {
      // Inside the try: terminate() may have closed the command since the run initialized it
      ExecutionContext executionContext = command.getExecutionContext();
      if (command instanceof ScalarCommand scalarCommand) {
        if (target != null) executionContext = target.context(executionContext);
        if (command instanceof KeyedStatefulCommand) {
          RunObserver.observe(runObserver, RunObserver::gap);
        }
        if (attributesWrites && command instanceof RecordHolder holder) {
          holder.holdFor(runContext.input);
        }
        // Process the event through a scalar command
        ScalarCommand.ProcessResult result =
            scalarCommand.process(events, runContext.callingUser, executionContext);
        noteOrigins(events, result);
        runContext.dagResult.handleNodeResult(
            runContext.callingUserTag,
            currentNodeId,
            upstreamNodeId,
            command.commandName(),
            runContext.runConfig,
            result.getOutput(),
            reportHeldFailures(
                currentNodeId,
                upstreamNodeId,
                command.commandName(),
                result.getFailureEvents(),
                runContext),
            counters);
        if (runContext.sourceTracker != null) {
          runContext.sourceTracker.record(
              currentNodeId,
              upstreamNodeId,
              result.getOutput(),
              events,
              result.getOutputCountsByInput());
        }
        if (CollectionUtils.isNotEmpty(result.getFailureEvents())) {
          counters.recordProcessingErrorSample(result.getFailureEvents().getFirst().errorMessage());
        }

        routeOutput(currentNodeId, command, result.getOutput(), downstreamEdges, runContext);
        return keptOrFailed(result.getOutput(), result.getFailureEvents());
      }
      if (command instanceof ScalarSinkCommand sinkCommand) {
        // Write to sink
        ScalarSinkCommand.SinkResult result =
            writeToSink(currentNodeId, sinkCommand, events, runContext, executionContext);
        claimFailuresOfThisRun(currentNodeId, events, result, runContext);
        RecordFleakData sinkOutputEvent = sinkResultToOutputEvent(result);
        runContext.dagResult.handleNodeResult(
            runContext.callingUserTag,
            currentNodeId,
            upstreamNodeId,
            command.commandName(),
            runContext.runConfig,
            List.of(sinkOutputEvent),
            reportHeldFailures(
                currentNodeId,
                upstreamNodeId,
                command.commandName(),
                result.getFailureEvents(),
                runContext),
            counters);
        Map<String, String> tags = new HashMap<>(runContext.callingUserTag);
        tags.put(METRIC_TAG_NODE_ID, currentNodeId);
        tags.put(METRIC_TAG_COMMAND_NAME, command.commandName());
        counters.increaseOutputEventCounter(result.getSuccessCount(), tags);

        if (runContext.dagResult.sinkResultMap.containsKey(currentNodeId)) {
          result.merge(runContext.dagResult.sinkResultMap.get(currentNodeId));
        }
        runContext.dagResult.sinkResultMap.put(currentNodeId, result);
        return events;
      }
    } catch (NodeExecutionException | PipelineTerminatedException e) {
      throw e;
    } catch (Exception e) {
      throw new NodeExecutionException(
          currentNodeId,
          command.commandName(),
          FleakErrorText.of(e).orElse("Processing the events failed"),
          e);
    }
    throw new IllegalStateException(
        String.format(
            "encountered unsupported command at downstream node: id=%s, commandName=%s",
            currentNodeId, command.commandName()));
  }

  /**
   * Writes to a sink on this thread. When termination stopped waiting for this write (see {@link
   * #lockPipelineUnlessASinkWriteIsStuck}), the state behind it was flushed and closed without the
   * pipeline lock, so the run ends here, before it touches any of it: the source reads the records
   * again.
   */
  private ScalarSinkCommand.SinkResult writeToSink(
      String nodeId,
      ScalarSinkCommand sinkCommand,
      List<RecordFleakData> events,
      RunContext runContext,
      ExecutionContext executionContext) {
    SinkWrite write = new SinkWrite(nodeId, events.size());
    sinkWrite = write;
    ScalarSinkCommand.SinkResult result = null;
    RuntimeException failure = null;
    try {
      // Without a DLQ and a commit that waits, nobody takes the rejected writes
      if (attributesWrites && sinkCommand instanceof CommitBarrierSink barrierSink) {
        barrierSink.attributeWritesTo(runContext.input);
      }
      result = sinkCommand.writeToSink(events, runContext.callingUser, executionContext);
    } catch (RuntimeException e) {
      failure = e;
    } finally {
      sinkWrite = null;
    }
    // Read after clearing sinkWrite, so termination either saw this write end or is seen here
    if (abandonedSinkWrite == write) {
      PipelineTerminatedException terminated =
          new PipelineTerminatedException(
              "Pipeline terminated while node " + nodeId + " was writing records");
      if (failure != null) terminated.addSuppressed(failure);
      throw terminated;
    }
    if (failure != null) throw failure;
    return result;
  }

  /**
   * A buffered sink's flush also sends records of earlier writes. Those handed over earlier in this
   * run, by another branch of the same input, fail this run. The rest came from inputs that were
   * already handled; the sink reports them through {@link #takeRejectedInputs} when writes are
   * attributed, and they are lost otherwise.
   */
  private void claimFailuresOfThisRun(
      String nodeId,
      List<RecordFleakData> events,
      ScalarSinkCommand.SinkResult result,
      RunContext runContext) {
    Set<RecordFleakData> writtenThisRun =
        runContext.sinkInputsByNodeId.computeIfAbsent(
            nodeId, id -> Collections.newSetFromMap(new IdentityHashMap<>()));
    if (result.getEarlierWriteFailureEvents().isEmpty()) {
      writtenThisRun.addAll(events);
      return;
    }
    List<ErrorOutput> failuresOfThisRun = new ArrayList<>(result.getFailureEvents());
    List<ErrorOutput> earlierFailures = new ArrayList<>();
    for (ErrorOutput failure : result.getEarlierWriteFailureEvents()) {
      if (writtenThisRun.contains(failure.inputEvent())) {
        failuresOfThisRun.add(failure);
      } else {
        earlierFailures.add(failure);
      }
    }
    writtenThisRun.addAll(events);
    result.setFailureEvents(failuresOfThisRun);
    result.setEarlierWriteFailureEvents(new ArrayList<>());
    if (!earlierFailures.isEmpty()) {
      log.error(
          "Flush on node {} failed for {} records of earlier inputs. {}: {}",
          nodeId,
          earlierFailures.size(),
          attributesWrites ? "Reported to the source to dead-letter" : "Records lost",
          earlierFailures.getFirst().errorMessage());
    }
  }

  private List<RecordFleakData> processBoundedEvent(
      String nodeId, String upstreamId, List<RecordFleakData> events, RunContext context) {
    BoundedExecution execution = context.bounded;
    execution.checkpoint();
    Invocation invocation =
        execution.start(
            nodeId, upstreamId, Phase.PROCESS, upstreamId == null ? context.bindingId : null);
    execution.records(invocation, Side.INPUT, events);
    var boundary = boundedDefinition.boundaries().get(nodeId);
    if (boundary != null) {
      Preconditions.checkState(
          boundary != BoundedDefinition.BoundaryRole.SOURCE_OUTPUT,
          "Source boundary cannot receive upstream records");
      execution.finish(
          invocation, events.size(), 0, boundary == BoundedDefinition.BoundaryRole.INPUT_ONLY);
      return events;
    }
    OperatorCommand command = compiledDagWithoutSource.lookupNode(nodeId).getNodeContent();
    Invocation previous = execution.enter(invocation);
    List<RecordFleakData> output = null;
    List<ErrorOutput> failureEvents = List.of();
    try {
      execution.checkpoint();
      if (command instanceof ScalarCommand scalar) {
        Long effect =
            boundedDefinition.externalNodeIds().contains(nodeId)
                ? execution.hooks(nodeId).effects().started()
                : null;
        ScalarCommand.ProcessResult result = null;
        try {
          result = scalar.process(events, context.callingUser, command.getExecutionContext());
        } finally {
          if (effect != null)
            execution
                .hooks(nodeId)
                .effects()
                .finished(
                    effect,
                    EffectOutcome.opaque(
                        result != null
                            && result.getInvocationFailure() == null
                            && result.getFailureEvents().isEmpty()));
        }
        execution.errors(invocation, result.getFailureEvents());
        output = result.getOutput();
        failureEvents = result.getFailureEvents();
        execution.records(invocation, Side.OUTPUT, output);
        if (result.getInvocationFailure() != null) {
          execution.failed(invocation, result.getInvocationFailure());
          execution.finish(invocation, events.size(), output.size(), false);
          return events;
        }
        execution.finish(
            invocation, events.size(), output.size(), result.getFailureEvents().isEmpty());
      } else if (command instanceof ScalarSinkCommand sink) {
        ScalarSinkCommand.SinkResult result =
            sink.writeToSink(events, context.callingUser, command.getExecutionContext());
        execution.errors(invocation, result.getFailureEvents());
        if (result.getInvocationFailure() != null)
          execution.failed(invocation, result.getInvocationFailure());
        execution.finish(
            invocation,
            events.size(),
            0,
            result.getFailureEvents().isEmpty() && result.getInvocationFailure() == null);
      } else {
        throw new IllegalStateException("Unsupported bounded operator: " + command.commandName());
      }
    } catch (ExecutionProgressStoppedException partial) {
      execution.errors(invocation, partial.errors());
      if (command instanceof ScalarCommand) {
        execution.records(invocation, Side.OUTPUT, partial.output());
      }
      execution.finish(invocation, events.size(), partial.output().size(), false);
      throw partial;
    } catch (ExecutionStoppedException failure) {
      throw failure;
    } catch (Exception failure) {
      execution.failed(invocation, failure);
      execution.finish(invocation, events.size(), 0, false);
      return events;
    } finally {
      execution.restore(previous);
    }
    execution.checkpoint();
    if (output == null) return events;
    routeToDownstream(
        nodeId,
        command.commandName(),
        output,
        compiledDagWithoutSource.downstreamEdges(nodeId),
        context);
    return keptOrFailed(output, failureEvents);
  }

  private void initializeBoundedCommand(
      String nodeId, OperatorCommand command, BoundedExecution execution) {
    if (command.isInitialized()) return;
    execution.checkpoint();
    Invocation invocation = execution.start(nodeId, null, Phase.INIT, null);
    Invocation previous = execution.enter(invocation);
    try {
      Long effect =
          boundedDefinition.externalNodeIds().contains(nodeId)
              ? execution.hooks(nodeId).effects().started()
              : null;
      boolean returnedSuccessfully = false;
      try {
        command.initialize(metricClientProvider);
        returnedSuccessfully = true;
      } finally {
        if (effect != null)
          execution
              .hooks(nodeId)
              .effects()
              .finished(effect, EffectOutcome.opaque(returnedSuccessfully));
      }
      execution.checkpoint();
      execution.finish(invocation, 0, 0, true);
    } catch (ExecutionStoppedException failure) {
      throw failure;
    } catch (Exception failure) {
      execution.failed(invocation, failure);
      execution.finish(invocation, 0, 0, false);
      throw new ExecutionStoppedException("Operator initialization failed: " + nodeId, failure);
    } finally {
      execution.restore(previous);
    }
  }

  public boolean isTerminated() {
    return terminated.get();
  }

  public void initializeCommands() {
    pipelineLock.lock();
    try {
      initializeAllCommands();
    } finally {
      pipelineLock.unlock();
    }
  }

  /**
   * Initialize all commands in the DAG. Should be called once before processing events. This method
   * is idempotent - calling it multiple times will only initialize each command once due to
   * double-checked locking in OperatorCommand.initialize().
   */
  private void initializeAllCommands() {
    for (Node<OperatorCommand> node : compiledDagWithoutSource.getNodes()) {
      OperatorCommand command = node.getNodeContent();
      synchronized (commandLifecycleLock) {
        if (commandsClosed) {
          throw new PipelineTerminatedException("Pipeline is terminated");
        }
      }
      RuntimeException failure = null;
      try {
        command.initialize(metricClientProvider);
      } catch (RuntimeException e) {
        failure = e;
      }
      // terminate() may have closed the commands while this one was initializing; close what
      // the initialization published unless closeAllCommands already closed it.
      synchronized (commandLifecycleLock) {
        if (commandsClosed) {
          if (!nodesClosedByTerminate.contains(node.getId())) terminateCommand(command);
          PipelineTerminatedException terminated =
              new PipelineTerminatedException(
                  "Pipeline terminated while initializing node " + node.getId());
          if (failure != null) terminated.addSuppressed(failure);
          throw terminated;
        }
      }
      if (failure != null && terminationDeadline.get() != null) {
        PipelineTerminatedException terminated =
            new PipelineTerminatedException(
                "Pipeline terminated while initializing node " + node.getId());
        terminated.addSuppressed(failure);
        throw terminated;
      }
      if (failure instanceof NodeExecutionException nodeFailure) throw nodeFailure;
      if (failure != null)
        throw new NodeExecutionException(
            node.getId(),
            command.commandName(),
            FleakErrorText.of(failure).orElse("Initialization failed"),
            failure);
      // Read after publishing the command, so termination either sees it or is seen here
      Instant deadline = terminationDeadline.get();
      if (deadline != null) {
        prepareSinkForTermination(node, deadline);
      }
    }
  }

  /**
   * Starts the background flush scheduler for time-triggered windows. No-op when the DAG has no
   * {@link WindowFlushable} node, so ordinary pipelines never spawn a thread. Meant for the
   * long-lived streaming path (see {@code DagExecutor}); the request/response path does not call
   * it.
   */
  public void startFlushScheduler(String callingUser) {
    startFlushScheduler(callingUser, DEFAULT_FLUSH_TICK_MS);
  }

  public synchronized void startFlushScheduler(String callingUser, long tickMs) {
    Preconditions.checkState(
        boundedDefinition == null, "Bounded executions do not run a window timer");
    if (terminated.get() || !hasWindowedNodes || flushScheduler != null) {
      return;
    }
    Preconditions.checkArgument(tickMs > 0, "flush tick must be positive, but was: %s", tickMs);
    // Windowed commands must be initialized before the timer can flush them.
    pipelineLock.lock();
    try {
      initializeAllCommands();
      flushCallingUser = callingUser;
    } finally {
      pipelineLock.unlock();
    }
    flushScheduler =
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t = new Thread(r, "zephflow-window-flush");
              t.setDaemon(true);
              return t;
            });
    flushTask =
        flushScheduler.scheduleWithFixedDelay(
            this::tickFlush, tickMs, tickMs, TimeUnit.MILLISECONDS);
    log.info(
        "started window flush scheduler with tick {}ms for {} nodes", tickMs, windowedNodes.size());
  }

  private void tickFlush() {
    try {
      flushDueWindows();
    } catch (Exception e) {
      log.error("error during scheduled window flush", e);
    } catch (Error e) {
      log.error("fatal error during scheduled window flush - scheduler will stop", e);
      throw e;
    }
  }

  /**
   * Fires due windows on every {@link WindowFlushable} node and routes their output downstream,
   * reusing the normal traversal so the records reach sinks exactly like {@code process} output.
   * Holds the pipeline lock for the whole pass so it never overlaps {@link #run}.
   */
  private void flushDueWindows() {
    pipelineLock.lock();
    try {
      // The abandoned writer released the lock while termination works without it
      if (abandonedSinkWrite != null) {
        return;
      }
      flushEachReportingLoss(windowedNodes, WINDOW_TIMER_FLUSH, "Window flush");
    } finally {
      pipelineLock.unlock();
    }
  }

  /**
   * Emits the pending output of every initialized {@link EndOfInputFlushable} node in topological
   * order. Each node's output is recorded as its step output, under its first upstream, and routed
   * downstream within {@code runContext}. A failing node is recorded and skipped, so the others
   * still flush.
   */
  private void flushEndOfInputNodes(RunContext runContext) {
    for (Node<OperatorCommand> node : endOfInputNodes) {
      if (runContext.bounded != null) {
        flushBoundedNode(node, runContext);
        continue;
      }
      flushNode(node, runContext, END_OF_INPUT_FLUSH);
    }
  }

  /** Returns the records the node flushed, already routed downstream. */
  private List<RecordFleakData> flushNode(
      Node<OperatorCommand> node, RunContext runContext, NodeFlush flush) {
    OperatorCommand command = node.getNodeContent();
    if (!command.isInitialized()) {
      return List.of();
    }
    String nodeId = node.getId();
    List<RecordFleakData> output;
    try {
      output = flush.flush(command, runContext.callingUser);
    } catch (Exception e) {
      log.error("flush failed at node {}", nodeId, e);
      String message = FleakErrorText.of(e).orElse("Flushing the node failed");
      runContext.dagResult.recordUnidentifiedFailure(nodeId, command.commandName(), message, 1);
      Map<String, String> tags = new HashMap<>(runContext.callingUserTag);
      tags.put(METRIC_TAG_NODE_ID, nodeId);
      tags.put(METRIC_TAG_COMMAND_NAME, command.commandName());
      counters.increaseErrorEventCounter(1, tags);
      recordProcessingErrorSample(command, message);
      return List.of();
    }
    if (CollectionUtils.isEmpty(output)) {
      return List.of();
    }
    runContext.dagResult.handleNodeResult(
        runContext.callingUserTag,
        nodeId,
        endOfInputUpstreams.get(nodeId),
        command.commandName(),
        runContext.runConfig,
        output,
        List.of(),
        counters);
    if (runContext.sourceTracker != null) {
      // Released from records held earlier, so with no single input each; noted so the nodes
      // downstream can still name them as sources.
      runContext.sourceTracker.record(nodeId, endOfInputUpstreams.get(nodeId), output, null, null);
    }
    routeOutput(
        nodeId, command, output, compiledDagWithoutSource.downstreamEdges(nodeId), runContext);
    return output;
  }

  private String firstUpstream(String nodeId) {
    List<Edge> upstream = compiledDagWithoutSource.upstreamEdges(nodeId);
    if (!upstream.isEmpty()) {
      return upstream.getFirst().getFrom();
    }
    return edgesFromSource.stream()
        .filter(e -> e.getTo().equals(nodeId))
        .map(Edge::getFrom)
        .findFirst()
        .orElse(nodeId);
  }

  private static List<Node<OperatorCommand>> topologicalOrder(Dag<OperatorCommand> dag) {
    Map<String, Integer> inDegree = new HashMap<>();
    for (Node<OperatorCommand> node : dag.getNodes()) {
      inDegree.put(node.getId(), dag.upstreamEdges(node.getId()).size());
    }
    Deque<Node<OperatorCommand>> ready = new ArrayDeque<>();
    for (Node<OperatorCommand> node : dag.getNodes()) {
      if (inDegree.get(node.getId()) == 0) {
        ready.add(node);
      }
    }
    List<Node<OperatorCommand>> ordered = new ArrayList<>();
    while (!ready.isEmpty()) {
      Node<OperatorCommand> node = ready.poll();
      ordered.add(node);
      for (Edge edge : dag.downstreamEdges(node.getId())) {
        if (inDegree.merge(edge.getTo(), -1, Integer::sum) == 0) {
          ready.add(dag.lookupNode(edge.getTo()));
        }
      }
    }
    return ordered;
  }

  private synchronized void stopFlushScheduler() {
    if (flushTask != null) {
      flushTask.cancel(false);
      flushTask = null;
    }
    if (flushScheduler != null) {
      flushScheduler.shutdown();
      try {
        if (!awaitUntilTheTerminationDeadline(
            Duration.ofSeconds(30),
            stepMillis -> flushScheduler.awaitTermination(stepMillis, TimeUnit.MILLISECONDS))) {
          log.warn("window flush scheduler did not terminate in time, forcing shutdown");
          flushScheduler.shutdownNow();
        }
      } catch (InterruptedException e) {
        log.warn("interrupted while shutting down window flush scheduler");
        flushScheduler.shutdownNow();
        Thread.currentThread().interrupt();
      }
      flushScheduler = null;
    }
  }

  private void flushBoundedNode(Node<OperatorCommand> node, RunContext context) {
    OperatorCommand command = node.getNodeContent();
    if (!command.isInitialized()) return;
    BoundedExecution execution = context.bounded;
    execution.checkpoint();
    Invocation invocation = execution.start(node.getId(), null, Phase.END_OF_INPUT, null);
    Invocation previous = execution.enter(invocation);
    List<RecordFleakData> output;
    try {
      output =
          ((EndOfInputFlushable) command)
              .flushAtEndOfInput(context.callingUser, command.getExecutionContext());
      execution.records(invocation, Side.OUTPUT, output);
      execution.finish(invocation, 0, output.size(), true);
    } catch (ExecutionStoppedException failure) {
      throw failure;
    } catch (Exception failure) {
      execution.failed(invocation, failure);
      execution.finish(invocation, 0, 0, false);
      return;
    } finally {
      execution.restore(previous);
    }
    execution.checkpoint();
    if (!output.isEmpty())
      routeToDownstream(
          node.getId(),
          command.commandName(),
          output,
          compiledDagWithoutSource.downstreamEdges(node.getId()),
          context);
  }

  public void terminate() {
    if (boundedDefinition != null) {
      disposeBounded(CompletionDisposition.ABORTED);
      return;
    }
    if (!terminated.compareAndSet(false, true)) {
      return;
    }
    try {
      // Before waiting for the running batch or tick, so a write retrying a down destination gives
      // up
      prepareForTermination(Instant.now().plus(DEFAULT_TERMINATION_TIMEOUT));
      // Stop the timer first (no concurrent flush), then emit all pending output (remaining
      // windows,
      // incomplete sample groups) while sinks are still open, and only then close the commands.
      stopFlushScheduler();
      // Every end-of-input node is keyed-stateful, so a DAG without keyed state has nothing to
      // flush
      if (!hasKeyedStatefulNodes) {
        awaitLastWrites();
        closeAllCommands();
        return;
      }
      // One hold of the lock for both, so no run() can add state after the flush that the close
      // would
      // then discard; a later run() finds the commands closed and reports the pipeline terminated.
      boolean locked = lockPipelineUnlessASinkWriteIsStuck();
      try {
        if (!endOfInputNodes.isEmpty()) {
          flushAtTermination();
        }
        // After the final flush, which a destination that never answers would leave no time for
        awaitLastWrites();
        closeAllCommands();
      } finally {
        if (locked) {
          pipelineLock.unlock();
        }
      }
    } finally {
      finishObservation();
      terminationFinished.countDown();
    }
  }

  private void finishObservation() {
    if (runObserver == null) return;
    if (sinkWrite != null || abandonedSinkWrite != null)
      RunObserver.observe(runObserver, RunObserver::gap);
    try {
      runObserver.finish();
    } catch (RuntimeException | LinkageError | AssertionError | StackOverflowError ignored) {
      // The missing terminal report is itself a coverage gap.
    }
  }

  /**
   * Waits for the running batch or tick to release the pipeline lock. One still inside a sink write
   * at the termination deadline is stuck in a destination call that neither ended at the deadline
   * nor answered its interrupt. Termination stops waiting for it and goes on without the lock: the
   * stuck thread touches no pipeline state while it writes, and ends its run when the write returns
   * (see {@link #writeToSink}).
   *
   * @return whether this thread holds the pipeline lock
   */
  private boolean lockPipelineUnlessASinkWriteIsStuck() {
    if (awaitUninterruptiblyUntilTheTerminationDeadline(
        stepMillis -> pipelineLock.tryLock(stepMillis, TimeUnit.MILLISECONDS))) {
      return true;
    }
    SinkWrite write = sinkWrite;
    if (write == null) {
      pipelineLock.lock();
      return true;
    }
    abandonedSinkWrite = write;
    // Read after publishing abandonedSinkWrite, so the writer either is still writing or sees it
    if (sinkWrite != write) {
      abandonedSinkWrite = null;
      pipelineLock.lock();
      return true;
    }
    undeliveredAtTheEnd.merge(write.nodeId, write.records, Long::sum);
    log.warn(
        "A sink write did not end by the termination deadline; terminating without waiting for it");
    return false;
  }

  @FunctionalInterface
  private interface TimedWait {
    boolean await(long millis) throws InterruptedException;
  }

  /**
   * Waits in short steps until {@code wait} succeeds, the termination deadline passes or {@code
   * atMost} (when given) has passed, so a deadline brought earlier meanwhile is honored.
   */
  private boolean awaitUntilTheTerminationDeadline(Duration atMost, TimedWait wait)
      throws InterruptedException {
    Instant giveUp = atMost == null ? null : Instant.now().plus(atMost);
    while (true) {
      long remaining = millisUntilTheTerminationDeadline();
      if (giveUp != null) {
        remaining =
            Math.min(remaining, Math.max(0, Duration.between(Instant.now(), giveUp).toMillis()));
      }
      if (wait.await(Math.min(remaining, DEADLINE_CHECK_MILLIS))) {
        return true;
      }
      if (remaining == 0) {
        return false;
      }
    }
  }

  private boolean awaitUninterruptiblyUntilTheTerminationDeadline(TimedWait wait) {
    boolean interrupted = false;
    try {
      while (true) {
        try {
          return awaitUntilTheTerminationDeadline(null, wait);
        } catch (InterruptedException e) {
          interrupted = true;
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Closing a buffered sink would cut off a last write that is merely slow. The sinks are waited
   * for side by side, so the final flush reaches the others while one never answers.
   */
  private void awaitLastWrites() {
    if (!finishesWrites) {
      return;
    }
    Future<?> writes = awaitOnItsOwnThread(() -> {}, CommitBarrierSink::closeCutsOffWrites);
    awaitUninterruptiblyUntilTheTerminationDeadline(
        stepMillis -> {
          try {
            writes.get(stepMillis, TimeUnit.MILLISECONDS);
          } catch (TimeoutException e) {
            return false;
          } catch (ExecutionException e) {
            log.debug("a last write was not delivered", e);
          }
          return true;
        });
  }

  private long millisUntilTheTerminationDeadline() {
    return Math.max(0, Duration.between(Instant.now(), terminationDeadline.get()).toMillis());
  }

  /** Waits for a {@link #terminate} under way, on any thread, to finish. */
  public boolean awaitTermination(Duration timeout) throws InterruptedException {
    return terminationFinished.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
  }

  /**
   * Starts termination: from now on sink writes give up on a destination that is down or does not
   * answer, by {@code deadline} at the latest, and records that fail are read again by the source.
   * A later call can only bring the deadline earlier, so a deadline set when the process is asked
   * to exit holds whether {@link #terminate} started before it or follows it.
   */
  public void prepareForTermination(Instant deadline) {
    Instant previous =
        terminationDeadline.getAndAccumulate(
            deadline,
            (current, offered) -> current == null || offered.isBefore(current) ? offered : current);
    if (previous != null && !deadline.isBefore(previous)) {
      return;
    }
    for (Node<OperatorCommand> node : compiledDagWithoutSource.getNodes()) {
      prepareSinkForTermination(node, deadline);
    }
  }

  private static void prepareSinkForTermination(Node<OperatorCommand> node, Instant deadline) {
    if (!(node.getNodeContent() instanceof ScalarSinkCommand sink) || !sink.isInitialized()) {
      return;
    }
    try {
      sink.prepareForTermination(deadline);
    } catch (RuntimeException e) {
      log.error("failed to prepare sink {} for termination", node.getId(), e);
    }
  }

  private void flushAtTermination() {
    flushEachReportingLoss(endOfInputNodes, END_OF_INPUT_FLUSH, "Final flush at termination");
  }

  /**
   * Flushes each node on its own, so one node's failure does not lose the others' output. The
   * source has committed the inputs behind this output, and it is not a source record the DLQ could
   * replay, so output that does not reach its sinks is lost: the traversal counts it as errors, and
   * it is logged here.
   */
  private void flushEachReportingLoss(
      List<Node<OperatorCommand>> nodes, NodeFlush flush, String occasion) {
    String callingUser = Objects.requireNonNullElse(flushCallingUser, "");
    Map<String, String> tags = getCallingUserTagAndEventTags(callingUser, null);
    for (Node<OperatorCommand> node : nodes) {
      RunContext runContext =
          RunContext.builder()
              .callingUser(callingUser)
              .callingUserTag(tags)
              .dagResult(new DagResult())
              .metricClientProvider(metricClientProvider)
              .runConfig(FLUSH_RUN_CONFIG)
              .build();
      try {
        List<RecordFleakData> output = flushNode(node, runContext, flush);
        logLostOutput(occasion, node.getId(), output.size(), runContext.dagResult);
        // Before that, the output of a window is not the last
        if (finishesWrites || terminationDeadline.get() != null) {
          runContext
              .dagResult
              .getUndeliveredRecordsByNode()
              .forEach((sinkId, records) -> undeliveredAtTheEnd.merge(sinkId, records, Long::sum));
        }
      } catch (PipelineTerminatedException e) {
        throw e;
      } catch (Exception e) {
        log.error("{} lost output of node {}", occasion, node.getId(), e);
      }
    }
  }

  private static void logLostOutput(
      String occasion, String nodeId, int emittedRecords, DagResult dagResult) {
    if (!dagResult.hasFailure()) {
      return;
    }
    Map<String, Long> failedRecordsByNode = dagResult.getFailedRecordsByNode();
    log.error(
        "{} lost output of node {} (records emitted: {}, failed: {}) at nodes {}: {}",
        occasion,
        nodeId,
        emittedRecords,
        failedRecordsByNode.values().stream().mapToLong(Long::longValue).sum(),
        failedRecordsByNode.entrySet().stream()
            .map(entry -> entry.getKey() + " (" + entry.getValue() + ")")
            .collect(Collectors.joining(", ")),
        dagResult.getFirstFailure().errorMessage());
  }

  @FunctionalInterface
  private interface NodeFlush {
    List<RecordFleakData> flush(OperatorCommand command, String callingUser) throws Exception;
  }

  private void closeAllCommands() {
    synchronized (commandLifecycleLock) {
      commandsClosed = true;
      for (Node<OperatorCommand> node : compiledDagWithoutSource.getNodes()) {
        if (node.getNodeContent().isInitialized()) nodesClosedByTerminate.add(node.getId());
        terminateCommand(node.getNodeContent());
      }
    }
  }

  private void terminateCommand(OperatorCommand command) {
    try {
      command.terminate();
    } catch (Exception e) {
      RunObserver.observe(runObserver, RunObserver::gap);
      log.error("failed to terminate command: {}", command, e);
    }
  }

  public record DagRunConfig(boolean includeErrorByStep, boolean includeOutputByStep) {}

  @Builder(toBuilder = true)
  private static class RunContext {
    String callingUser;
    Map<String, String> callingUserTag;
    MetricClientProvider metricClientProvider;
    DagResult dagResult;
    NoSourceDagRunner.DagRunConfig runConfig;
    BoundedExecution bounded;
    String bindingId;

    /** With step output only: notes where each output record came from. */
    OutputSourceTracker sourceTracker;

    /** The records the source handed to this run; null for a flush no input stands behind. */
    List<RecordFleakData> input;

    /** The records each sink received in this run, by identity. */
    @Builder.Default Map<String, Set<RecordFleakData>> sinkInputsByNodeId = new HashMap<>();
  }
}
