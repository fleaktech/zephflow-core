"""Measure a single PR test invocation, including the custom JUnit queue."""

import json
import math
import os
from pathlib import Path
import subprocess  # nosec B404 - launch the checked-in PR workflow command
import sys
import tempfile
from uuid import uuid4

CLASS_TARGET_SECONDS = 45
CLASS_SECONDS = 60
RUN_SECONDS = 450
QUEUE = ':lib:test'
INFRA = ':testRuntimePolicy'
GOLDEN = {':lib:goldenTest'}
TASKS = GOLDEN | {QUEUE, INFRA, ':api:test', ':clistarter:test', ':lib:lowMemoryTest', ':runner:test'}


def active_seconds(intervals):
    total = 0
    previous = None
    for start, end in sorted(intervals):
        if previous is None or start >= previous:
            total += end - start
        elif end > previous:
            total += end - previous
        previous = end if previous is None else max(previous, end)
    return total / 1_000_000_000


def rows(path, errors):
    try:
        with path.open('rb') as stream:
            for index, line in enumerate(stream, 1):
                try:
                    row = json.loads(line.decode('utf-8'))
                    if isinstance(row, dict):
                        yield row
                        continue
                except ValueError:
                    pass
                errors.append(f'{path.name}:{index} invalid timing record')
    except OSError as error:
        errors.append(str(error))


def measure(classes, task, name, duration, errors):
    if (not isinstance(name, str) or not name.strip()
            or type(duration) not in (int, float) or duration < 0
            or duration > sys.float_info.max or not math.isfinite(duration)):
        errors.append(f'{task} invalid class measurement for {name}')
        return
    key = task, name
    if key in classes:
        errors.append(f'{task} duplicate class {name}')
    classes[key] = max(classes.get(key, 0), duration / 1000)


def queue_classes(directory, classes, errors):
    # The timeline is flushed during execution. The second copy is written at shutdown.
    try:
        run = Path((directory / 'queue-path').read_text(encoding='utf-8'))
        if not run.is_absolute() or run.name != directory.name:
            errors.append(f'{QUEUE} invalid or stale queue directory')
            return
    except (OSError, UnicodeError) as error:
        errors.append(str(error))
        return
    assigned = {}
    completed = {}
    for filename in ('timeline.jsonl', 'classes.jsonl'):
        seen = set()
        for row in rows(run / filename, errors):
            event = row.get('event')
            if event not in ('assign', 'done'):
                if not isinstance(event, str) or filename != 'timeline.jsonl':
                    errors.append(f'{QUEUE} invalid event in {filename}')
                continue
            name = row.get('class_name')
            identity = row.get('worker'), row.get('request')
            if not isinstance(name, str) or not name.strip():
                errors.append(f'{QUEUE} invalid class name')
                continue
            if any(type(value) is not int or value < 0 for value in identity):
                errors.append(f'{QUEUE} invalid queue identity for {name}')
            if event == 'assign':
                if name in assigned or filename != 'timeline.jsonl':
                    errors.append(f'{QUEUE} duplicate or unexpected assignment {name}')
                assigned[name] = identity
                continue
            if type(row.get('tests')) is not int or row['tests'] < 0:
                errors.append(f'{QUEUE} invalid test count for {name}')
            if name in seen or row.get('task') != QUEUE or assigned.get(name) != identity:
                errors.append(f'{QUEUE} duplicate or mismatched completion {name}')
            seen.add(name)
            # Python compares True equal to 1 and False equal to 0, even inside a dict.
            duration = row.get('duration_ms')
            if completed.get(name) != row or isinstance(duration, bool):
                measure(classes, QUEUE, name, duration, errors)
                completed[name] = row
        for missing in sorted(set(assigned).difference(seen)):
            errors.append(f'{QUEUE} missing completion for {missing} in {filename}')
    try:
        selected = json.loads((run / 'order.json').read_text(encoding='utf-8'))
        if isinstance(selected, list):
            for name in selected:
                if isinstance(name, str) and name not in assigned:
                    errors.append(f'{QUEUE} missing assignment for {name}')
        if (not isinstance(selected, list) or not selected
                or len(selected) != len(completed) or set(selected) != set(completed)
                or set(selected) != set(assigned)
                or any(assigned[name][1] != i for i, name in enumerate(selected))):
            errors.append(f'{QUEUE} invalid or incomplete queue order')
    except (OSError, ValueError, TypeError) as error:
        errors.append(f'{QUEUE} {error}')
    try:
        result = json.loads((run / 'result.json').read_text(encoding='utf-8'))
        if (not isinstance(result, dict)
                or type(result.get('tests')) is not int or result['tests'] <= 0
                or result['tests'] != sum(row.get('tests') for row in completed.values())
                or result.get('task') != QUEUE or result.get('success') is not True
                or type(result.get('selected_classes')) is not int
                or type(result.get('completed_classes')) is not int
                or result.get('selected_classes') != len(assigned)
                or result.get('completed_classes') != len(completed)):
            errors.append(f'{QUEUE} incomplete or failed queue')
    except (OSError, ValueError, TypeError) as error:
        errors.append(f'{QUEUE} {error}')


def evaluate(directory, required):
    errors, intervals, classes = [], [], {}
    task_ns = {}
    expected, finished, roots, counts = set(required), set(), {}, {}
    no_source, activity = set(), set()
    graph = False
    records = list(rows(directory / 'gradle.jsonl', errors))
    if INFRA in required:
        records.extend(rows(directory / 'python.jsonl', errors))
    for row in records:
        kind = row.get('kind')
        if kind == 'graph':
            tasks = row.get('tasks')
            if (graph or not isinstance(tasks, list)
                    or not all(isinstance(item, str) and item for item in tasks)
                    or len(set(tasks)) != len(tasks)):
                errors.append('Invalid test task graph')
                continue
            for missing in sorted(required.difference(tasks)):
                errors.append(f'{missing} missing from test task graph')
            expected.update(tasks)
            graph = True
            continue
        task = row.get('task')
        if not isinstance(task, str) or not task:
            errors.append('Missing task name')
            continue
        if task not in expected:
            errors.append(f'Unexpected test task {task}')
        if kind == 'task':
            if task in finished:
                errors.append(f'{task} duplicate interval')
            finished.add(task)
            if (row.get('skipped') is True and row.get('reason') == 'NO-SOURCE'
                    and task not in required and row.get('failed') is False):
                no_source.add(task)
                continue
            if (row.get('skipped') is not False or row.get('failed') is not False
                    or row.get('reason') is not None):
                errors.append(f"{task} failed or skipped ({row.get('reason')})")
                if row.get('skipped'):
                    continue
            start, end = row.get('start'), row.get('end')
            if type(start) is not int or type(end) is not int or end <= start:
                errors.append(f'{task} invalid interval')
            else:
                intervals.append((start, end))
                task_ns[task] = end - start
                print(f'Test runtime: {task} [{start}, {end}) ns')
            if task != QUEUE:
                counts.setdefault(task, 0)
        elif kind in ('class', 'suite'):
            activity.add(task)
            if kind == 'class' and task != QUEUE:
                measure(classes, task, row.get('name'), row.get('duration_ms'), errors)
            tests = row.get('tests')
            if type(tests) is not int or tests < 0 or task == QUEUE:
                errors.append(f'{task} invalid test count or source')
                continue
            if kind == 'suite':
                if task in roots:
                    errors.append(f'{task} duplicate suite')
                roots[task] = tests
            else:
                counts[task] = counts.get(task, 0) + tests
        else:
            errors.append(f'{task} unknown timing record')
    if not graph:
        errors.append('Missing test task graph')
    for task in sorted(no_source & activity):
        errors.append(f'{task} marked NO-SOURCE but reported test results')
    for task in sorted(expected - finished):
        errors.append(f'{task} missing task interval')
    for task in sorted(counts.keys() | roots.keys()):
        if not counts.get(task) or counts[task] != roots.get(task):
            errors.append(f'{task} incomplete class timings')
    if QUEUE in expected:
        queue_classes(directory, classes, errors)
    for (task, name), duration in classes.items():
        # Gradle reports class endpoints to millisecond precision. Parallel classes can overlap.
        if task in task_ns and duration > (task_ns[task] + 1_000_000) / 1_000_000_000:
            errors.append(f'{task} class {name} lasted longer than its task')
    total = active_seconds(intervals)
    print(f'Test runtime: {len(classes)} classes, {total:.6f}s active (limit {RUN_SECONDS}s)')
    leaders = sorted(classes.items(), key=lambda item: -item[1])
    for rank, ((task, name), duration) in enumerate(leaders, start=1):
        meets_target = duration < CLASS_TARGET_SECONDS
        if rank > 20 and meets_target:
            break
        label = 'Slowest class' if rank == 1 else f'Class #{rank}'
        note = '' if meets_target else f' (target <{CLASS_TARGET_SECONDS}s missed)'
        print(f'{label}: {task} {name} {duration:.6f}s (limit {CLASS_SECONDS}s){note}')
    violations = [f'{task} {name} took {duration:.9f}s (limit {CLASS_SECONDS}s)'
                  for (task, name), duration in sorted(classes.items()) if duration > CLASS_SECONDS]
    if total > RUN_SECONDS:
        violations.append(f'Active test time {total:.9f}s exceeds {RUN_SECONDS}s')
    return errors, violations


def report_violations(violations):
    if os.environ.get('GITHUB_ACTIONS') == 'true':
        print('::error title=Test runtime limit exceeded::Optimize slow tests first. '
              'See the TEST RUNTIME LIMIT EXCEEDED section in the test log.', flush=True)
    border = '=' * 84
    headroom = CLASS_SECONDS - CLASS_TARGET_SECONDS
    details = '\n'.join(f'Test runtime: {violation}' for violation in violations)
    print(f'\n{border}\nTEST RUNTIME LIMIT EXCEEDED\n{border}\n'
          f'Each test class has a {CLASS_SECONDS}-second limit.\n'
          f'We optimized for a {CLASS_TARGET_SECONDS}-second target to leave {headroom} seconds of headroom.\n'
          f'Only times above {CLASS_SECONDS} seconds fail the per-class check.\n\n'
          f'{details}\n\n'
          'These limits already include generous headroom.\n'
          '1. Find and optimize the slow tests before proposing a higher limit.\n'
          '2. No one may raise a limit without team agreement.\n'
          '3. Report every change to test runtime metrics or limits to @engineering on Slack.\n'
          f'{border}\n', file=sys.stderr)


def run(command, required):
    with tempfile.TemporaryDirectory(prefix='test-runtime-') as name:
        directory = Path(name) / str(uuid4())
        directory.mkdir()
        # CI supplies the complete argument list. No branch names or PR data enter this command.
        environment = dict(os.environ, CI_TEST_TIMING_DIR=str(directory))
        # nosemgrep: python.lang.security.audit.dangerous-subprocess-use-audit.dangerous-subprocess-use-audit
        status = subprocess.call(command, env=environment, shell=False)  # nosec B603
        errors, violations = evaluate(directory, required)
    sys.stdout.flush()
    for problem in errors:
        print('Test runtime:', problem, file=sys.stderr)
    if violations:
        report_violations(violations)
    return status or int(bool(errors or violations))


def timed_loader(record, clock):
    import unittest

    # unittest tears down a class at the next class boundary or at the end of the
    # outer suite. Measuring a nested suite's run() would miss that teardown.
    active = {}

    class TimedSuite(unittest.TestSuite):
        def _handleClassSetUp(self, test, result):
            case = type(test)
            if case not in active:
                active[case] = clock(), result.testsRun
            super()._handleClassSetUp(test, result)

        def _tearDownPreviousClass(self, test, result):
            previous = getattr(result, '_previousTestClass', None)
            try:
                super()._tearDownPreviousClass(test, result)
            finally:
                if previous in active and previous is not type(test):
                    start, before = active.pop(previous)
                    record('class', result.testsRun - before,
                           name=f'{previous.__module__}.{previous.__qualname__}',
                           duration_ms=(clock() - start) / 1_000_000)

    loader = unittest.TestLoader()
    loader.suiteClass = TimedSuite
    return loader


def infrastructure():
    import time
    import unittest

    output = Path(os.environ['CI_TEST_TIMING_DIR']) / 'python.jsonl'

    def record(kind, tests, **fields):
        with output.open('a', encoding='utf-8') as stream:
            print(json.dumps(dict(kind=kind, task=INFRA, tests=tests, **fields)), file=stream)

    loader = timed_loader(record, time.monotonic_ns)
    tests = loader.discover('scripts', pattern='test_check_runtime.py')
    result = unittest.TextTestRunner().run(tests)
    record('suite', result.testsRun)
    return int(not result.wasSuccessful())


if __name__ == '__main__':
    if sys.argv[1:] == ['--infrastructure']:
        sys.exit(infrastructure())
    sys.exit(run(sys.argv[2:], GOLDEN if sys.argv[1] == 'golden' else TASKS))
