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

import static io.fleak.zephflow.lib.utils.MiscUtils.*;
import static io.fleak.zephflow.runner.Constants.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import io.fleak.zephflow.api.metric.FleakCounter;
import io.fleak.zephflow.api.metric.FleakGauge;
import io.fleak.zephflow.api.metric.FleakStopWatch;
import io.fleak.zephflow.api.metric.MetricClientProvider;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class RunSummaryMetricClientProviderTest {

  @Test
  void accumulatesCounterTotalsByNameAcrossTagsAndInstances() {
    MetricClientProvider delegate = mock(MetricClientProvider.class);
    FleakCounter delegateCounter = mock(FleakCounter.class);
    when(delegate.counter(any(), any())).thenReturn(delegateCounter);

    RunSummaryMetricClientProvider provider = new RunSummaryMetricClientProvider(delegate);

    provider.counter("input_event_count", Map.of("node_id", "a")).increase(5, Map.of());
    provider.counter("input_event_count", Map.of("node_id", "b")).increase(Map.of());
    provider.counter("sink_output_count", Map.of()).increase(3, Map.of());

    RunSummary summary = provider.summarize();
    assertEquals(6L, summary.counterTotal("input_event_count"));
    assertEquals(3L, summary.counterTotal("sink_output_count"));
    assertEquals(0L, summary.counterTotal("nonexistent"));

    verify(delegateCounter).increase(eq(5L), any());
    verify(delegateCounter).increase(any());
    verify(delegateCounter).increase(eq(3L), any());
  }

  @Test
  void readsTheTotalOfOneNodesCounter() {
    MetricClientProvider delegate = mock(MetricClientProvider.class);
    when(delegate.counter(any(), any())).thenReturn(mock(FleakCounter.class));
    RunSummaryMetricClientProvider provider = new RunSummaryMetricClientProvider(delegate);

    FleakCounter kafkaInput =
        provider.counter(METRIC_NAME_INPUT_EVENT_COUNT, Map.of("node_id", "kafka"));
    kafkaInput.increase(5, Map.of());
    kafkaInput.increase(Map.of());
    provider
        .counter(METRIC_NAME_INPUT_EVENT_COUNT, Map.of("node_id", "eval"))
        .increase(9, Map.of());

    assertEquals(6L, provider.nodeCounterTotal("kafka", METRIC_NAME_INPUT_EVENT_COUNT));
    assertNull(provider.nodeCounterTotal("kafka", METRIC_NAME_SINK_OUTPUT_COUNT));
    assertNull(provider.nodeCounterTotal("missing", METRIC_NAME_INPUT_EVENT_COUNT));
  }

  @Test
  void breaksDeliveryDownPerSinkNode() {
    MetricClientProvider delegate = mock(MetricClientProvider.class);
    FleakCounter delegateCounter = mock(FleakCounter.class);
    when(delegate.counter(any(), any())).thenReturn(delegateCounter);

    RunSummaryMetricClientProvider provider = new RunSummaryMetricClientProvider(delegate);
    Map<String, String> s3Tags = Map.of("node_id", "s3", "command_name", "s3sink");
    Map<String, String> sentinelTags =
        Map.of("node_id", "sentinel", "command_name", "azuremonitorsink");

    // a non-sink node: has input but no sink_output_count, so it is not listed
    provider
        .counter(METRIC_NAME_INPUT_EVENT_COUNT, Map.of("node_id", "eval"))
        .increase(4, Map.of());

    provider.counter(METRIC_NAME_INPUT_EVENT_COUNT, s3Tags).increase(3, Map.of());
    provider.counter(METRIC_NAME_SINK_OUTPUT_COUNT, s3Tags).increase(3, Map.of());
    provider.counter(METRIC_NAME_SINK_ERROR_COUNT, s3Tags);

    provider.counter(METRIC_NAME_INPUT_EVENT_COUNT, sentinelTags).increase(4, Map.of());
    provider.counter(METRIC_NAME_SINK_OUTPUT_COUNT, sentinelTags);
    FleakCounter sentinelErrors = provider.counter(METRIC_NAME_SINK_ERROR_COUNT, sentinelTags);
    sentinelErrors.increase(2, Map.of());
    sentinelErrors.recordErrorSample("token: 401");
    sentinelErrors.increase(2, Map.of());
    sentinelErrors.recordErrorSample("later failure");

    RunSummary summary = provider.summarize();

    assertEquals(
        List.of(
            new RunSummary.SinkSummary("s3", "s3sink", 3, 3, 0, null),
            new RunSummary.SinkSummary("sentinel", "azuremonitorsink", 4, 0, 4, "token: 401")),
        summary.sinks());
    verify(delegateCounter).recordErrorSample("token: 401");
  }

  @Test
  void truncatesLongErrorSamples() {
    MetricClientProvider delegate = mock(MetricClientProvider.class);
    when(delegate.counter(any(), any())).thenReturn(mock(FleakCounter.class));
    RunSummaryMetricClientProvider provider = new RunSummaryMetricClientProvider(delegate);
    Map<String, String> tags = Map.of("node_id", "sink", "command_name", "httpsink");

    provider.counter(METRIC_NAME_SINK_OUTPUT_COUNT, tags);
    FleakCounter errors = provider.counter(METRIC_NAME_SINK_ERROR_COUNT, tags);
    errors.increase(1, Map.of());
    errors.recordErrorSample("x".repeat(2000));

    String firstError = provider.summarize().sinks().getFirst().firstError();
    assertEquals(RunSummaryMetricClientProvider.MAX_ERROR_SAMPLE_LENGTH + 1, firstError.length());
  }

  @Test
  void ignoresUntaggedCountersAndBlankErrorSamples() {
    MetricClientProvider delegate = mock(MetricClientProvider.class);
    when(delegate.counter(any(), any())).thenReturn(mock(FleakCounter.class));
    RunSummaryMetricClientProvider provider = new RunSummaryMetricClientProvider(delegate);

    // counters without a node_id still count globally, but belong to no sink
    FleakCounter untagged = provider.counter(METRIC_NAME_SINK_OUTPUT_COUNT, null);
    untagged.increase(Map.of());
    untagged.recordErrorSample("dropped");

    Map<String, String> tags = Map.of("node_id", "sink", "command_name", "httpsink");
    provider.counter(METRIC_NAME_SINK_OUTPUT_COUNT, tags).increase(Map.of());
    FleakCounter errors = provider.counter(METRIC_NAME_SINK_ERROR_COUNT, tags);
    errors.increase(Map.of());
    errors.recordErrorSample(null);
    errors.recordErrorSample("  ");
    errors.recordErrorSample("real cause");

    RunSummary summary = provider.summarize();

    assertEquals(2, summary.counterTotal(METRIC_NAME_SINK_OUTPUT_COUNT));
    assertEquals(
        List.of(new RunSummary.SinkSummary("sink", "httpsink", 0, 1, 1, "real cause")),
        summary.sinks());
  }

  @Test
  void keepsFirstProcessingErrorSampleTruncated() {
    MetricClientProvider delegate = mock(MetricClientProvider.class);
    FleakCounter delegateCounter = mock(FleakCounter.class);
    when(delegate.counter(any(), any())).thenReturn(delegateCounter);
    RunSummaryMetricClientProvider provider = new RunSummaryMetricClientProvider(delegate);
    DagRunCounters counters =
        DagRunCounters.createPipelineCounters(provider, Map.of("service", "svc"));
    String firstMessage = "first " + "x".repeat(2000);

    counters.increaseErrorEventCounter(3, Map.of("node_id", "eval"));
    counters.recordProcessingErrorSample(firstMessage);
    counters.recordProcessingErrorSample("second");

    RunSummary summary = provider.summarize();
    assertEquals(3L, summary.counterTotal(METRIC_NAME_PIPELINE_ERROR_EVENT));
    assertEquals(
        firstMessage.substring(0, RunSummaryMetricClientProvider.MAX_ERROR_SAMPLE_LENGTH) + "…",
        summary.processingErrorSample());
    assertEquals(List.of(), summary.sinks());
    verify(delegateCounter).recordErrorSample(firstMessage);
  }

  @Test
  void hasNoProcessingErrorSampleWhenNoneRecorded() {
    MetricClientProvider delegate = mock(MetricClientProvider.class);
    when(delegate.counter(any(), any())).thenReturn(mock(FleakCounter.class));
    RunSummaryMetricClientProvider provider = new RunSummaryMetricClientProvider(delegate);
    Map<String, String> tags = Map.of("node_id", "sink", "command_name", "httpsink");
    provider.counter(METRIC_NAME_SINK_OUTPUT_COUNT, tags);
    FleakCounter sinkErrors = provider.counter(METRIC_NAME_SINK_ERROR_COUNT, tags);
    sinkErrors.increase(Map.of());
    sinkErrors.recordErrorSample("sink down");

    assertNull(provider.summarize().processingErrorSample());
  }

  @Test
  void delegatesGaugeStopWatchAndClose() {
    MetricClientProvider delegate = mock(MetricClientProvider.class);
    @SuppressWarnings("unchecked")
    FleakGauge<Long> gauge = mock(FleakGauge.class);
    FleakStopWatch stopWatch = mock(FleakStopWatch.class);
    when(delegate.gauge(eq("g"), any(), anyLong())).thenReturn(gauge);
    when(delegate.stopWatch(eq("sw"), any())).thenReturn(stopWatch);

    RunSummaryMetricClientProvider provider = new RunSummaryMetricClientProvider(delegate);

    assertSame(gauge, provider.gauge("g", Map.of(), 1L));
    assertSame(stopWatch, provider.stopWatch("sw", Map.of()));
    provider.close();
    verify(delegate).close();
  }

  @Test
  void summaryTextReportsCoreCounters() {
    RunSummary summary =
        new RunSummary(
            Map.of(
                METRIC_NAME_PIPELINE_INPUT_EVENT, 0L,
                METRIC_NAME_INPUT_DESER_ERR_COUNT, 2L,
                METRIC_NAME_SINK_OUTPUT_COUNT, 0L));

    assertEquals(
        "input events: 0, deserialize failures: 2, output events: 0", summary.summaryText());
  }

  @Test
  void summaryTextIncludesOptionalCountersOnlyWhenPositive() {
    RunSummary summary =
        new RunSummary(
            Map.of(
                METRIC_NAME_PIPELINE_INPUT_EVENT, 10L,
                METRIC_NAME_SINK_OUTPUT_COUNT, 7L,
                METRIC_NAME_SKIPPED_OBJECT_COUNT, 1L,
                METRIC_NAME_SINK_ERROR_COUNT, 3L,
                METRIC_NAME_PIPELINE_ERROR_EVENT, 4L));

    assertEquals(
        "input events: 10, deserialize failures: 0, output events: 7,"
            + " skipped objects: 1, sink errors: 3, processing errors: 4",
        summary.summaryText());
  }

  @Test
  void summaryTextReportsDeadLettersTheStoreRefused() {
    RunSummary summary =
        new RunSummary(
            Map.of(
                METRIC_NAME_PIPELINE_INPUT_EVENT, 10L,
                METRIC_NAME_SINK_OUTPUT_COUNT, 6L,
                METRIC_NAME_PIPELINE_ERROR_EVENT, 4L,
                METRIC_NAME_DLQ_RECORDS_NOT_WRITTEN, 3L));

    assertEquals(
        "input events: 10, deserialize failures: 0, output events: 6,"
            + " processing errors: 4, dead letters not written: 3",
        summary.summaryText());
  }

  @Test
  void dlqWriteErrorsReachTheSummaryThroughTheProvider() {
    MetricClientProvider delegate = mock(MetricClientProvider.class);
    when(delegate.counter(any(), any())).thenReturn(mock(FleakCounter.class));
    RunSummaryMetricClientProvider provider = new RunSummaryMetricClientProvider(delegate);

    provider
        .counter(METRIC_NAME_DLQ_RECORDS_NOT_WRITTEN, Map.of(METRIC_TAG_NODE_ID, "source"))
        .increase(2, Map.of());

    assertEquals(
        new RunSummary(Map.of(METRIC_NAME_DLQ_RECORDS_NOT_WRITTEN, 2L), List.of()),
        provider.summarize());
  }
}
