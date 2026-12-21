# Fleak ZephFlow

> A lightweight, high-performance framework for stateless data processing

ZephFlow is a streamlined framework designed to make stateless data processing simple, reliable, and efficient. It
provides an intuitive way to create and execute stateless data processing pipelines.

## Features

✨ **Simple by Design** - Intuitive APIs and clean abstractions to reduce complexity  
🚀 **High Performance** - Optimized for low-latency processing  
🔒 **Reliable** - Robust error handling with dead-letter queue support  
🧩 **Composable** - Build complex workflows from simple, reusable components  
🌐 **Flexible Deployment** - Run embedded in applications or as a standalone process  
🔍 **Data Validation** - Built-in assertion capabilities for data quality control

## Documentation

For detailed documentation about ZephFlow, please visit our [doc site](https://docs.fleak.ai/zephflow).

## Slack Community
Join the Slack Workspace [here](https://join.slack.com/t/fleak-hq/shared_invite/zt-361k9cnhf-9~mmjpOH1IbZfRxeXplfKA).

## Prerequisites
Java 21

## Parallel tests

The `lib` tests can use the shared JVM queue adapted from `dynamicapi`:

```sh
./gradlew :lib:test :lib:jacocoTestReport -PtestQueue=true -DtestForks=4
```

This requires Python 3 (standard library only), Java 21 and the same Docker services as
the existing integration tests. Each JVM takes another test class as soon as it finishes
the previous one; methods within a JVM run sequentially. `testForks` sets the number of
JVMs and defaults to the existing half-CPU setting. The current test heap and JVM arguments
are preserved.

The queue is opt-in. Without `-PtestQueue=true`, Gradle uses its normal test runner.
Filtered `--tests` runs, JUnit engine filters and `--test-dry-run` use the normal runner. Golden tests
and low-memory tests run separately from the queue. Both `check` and `build` run
`:lib:lowMemoryTest` with a fresh 64 MiB JVM per class. Up to four classes run at once,
limited by available processors and Gradle workers. To filter the decoder checks, use
`--tests '*CodecLowMemoryDecodeTest'` for the six codecs, `--tests '*AutomaticLowMemoryDecodeTest'`
for automatic framing, or `--tests '*LowMemoryDecodeTest'` for all decoder classes.

JUnit XML, HTML and JaCoCo reports keep their usual locations under `lib/build`.
Per-worker logs, execution timelines and run summaries are under `lib/build/test-queue/runs`.
Successful runs save class durations in `lib/build/test-queue/durations.json` for scheduling
later runs; `clean` removes this local history. Classes without recorded durations run first,
followed by known classes from longest to shortest.

The CI/CD workflow uses 5 queue JVMs for pull requests and 4 for other builds, each with a
512 MiB maximum heap on the existing `ubuntu-latest` runner. Before the build, it copies the measured starting priorities
from `scripts/test-queue/durations.json` into the local history file. This gives fresh runners
a duration-based order on their first run. Successful runs update the copy under `build/`;
they do not modify the versioned starting priorities. The durations affect scheduling only,
not which tests run. Local runs remain opt-in.

Run the queue's regression tests without containers or external services:

```sh
./gradlew :lib:testQueueInfrastructure -PtestQueue=true
```

### Explicit regression tests

Ordinary builds retain the fast Kafka delivery checks, Kinesis record processing, S3 retry
and accounting checks, and memory-bound decoding. Run the following separately when the
broker, scheduler, HTTP client deadlines or full input sizes matter.

```sh
./gradlew :runner:brokerRestartTest
./gradlew :lib:serviceRegressionTest --tests '*KinesisSourceLocalStackTest'
./gradlew :lib:serviceRegressionTest --tests '*S3DlqWriterDeadlineTest'
./gradlew :lib:fullSizeLowMemoryTest
```

The first two commands use Docker. The S3 deadline checks wait on a silent HTTP server.
The last command exercises the original 300 MiB automatic framing inputs under a 64 MiB heap.

The following task runs the million-document YAML parser, the 100,000-line framing benchmark
and the real Kafka producer metadata timeout. Ordinary tests retain the full error-summary
count, a smaller real YAML input and framing comparison, and a simulated broker lookup failure.

```sh
./gradlew :lib:extendedRegressionTest
./gradlew :lib:extendedRegressionTest --tests '*KafkaSinkBadConfigTimingTest'
```

All explicit regression tasks are independent of `check` and `build`.

## Current Version
v0.4.4

Import Zephflow from Gradle
```groovy
implementation 'io.fleak.zephflow:runner:0.4.4'
```

Import Zephflow from Maven
```xml

<dependency>
  <groupId>io.fleak.zephflow</groupId>
  <artifactId>runner</artifactId>
  <version>0.4.4</version>
</dependency>
```


---

© 2025 Fleak Tech Inc.
