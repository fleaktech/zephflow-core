"""Hosted regression checks for the PR test runtime policy."""

import contextlib
import io
import json
import os
from pathlib import Path
import subprocess  # nosec B404 - the CLI regression runs this same interpreter
import sys
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

import check_test_runtime as runtime
import queue_history
import restore_queue_history
import test_queue

TASK = ':example:test'
SECOND = 1_000_000_000


def write(path, records):
    path.write_text(''.join(json.dumps(row) + '\n' for row in records), encoding='utf-8')


def native(duration=60000, end=450 * SECOND):
    return [
        dict(kind='graph', tasks=[TASK]),
        dict(kind='class', task=TASK, name='Example', duration_ms=duration, tests=3),
        dict(kind='suite', task=TASK, tests=3),
        dict(kind='task', task=TASK, start=0, end=end, failed=False, skipped=False),
    ]


def fixture_command(scenario):
    if scenario == 'missing':
        return 0
    # A child process writes the same files as Gradle and the queue in its own invocation.
    directory = Path(os.environ['CI_TEST_TIMING_DIR'])
    if scenario.startswith('golden-'):
        records = [dict(row, task=':lib:goldenTest') for row in native()]
        records[0] = dict(kind='graph', tasks=[':lib:goldenTest'])
        if scenario == 'golden-both':
            records[1]['duration_ms'] += 1
            records[-1]['end'] += 1
        write(directory / 'gradle.jsonl', records)
        return 0
    records = [dict(kind='graph', tasks=sorted(runtime.TASKS))]
    for task in sorted(runtime.TASKS):
        records.append(dict(native()[-1], task=task))
        if task == runtime.QUEUE:
            run = directory / 'runs' / directory.name
            run.mkdir(parents=True)
            (directory / 'queue-path').write_text(str(run))
            assignment = dict(event='assign', worker=1, request=0, class_name='Queued')
            done = dict(assignment, event='done', task=task, duration_ms=5000, tests=1)
            write(run / 'timeline.jsonl', [assignment, done])
            write(run / 'classes.jsonl', [done])
            (run / 'order.json').write_text('["Queued"]')
            (run / 'result.json').write_text(json.dumps(dict(
                task=task, success=True, selected_classes=1, completed_classes=1, tests=1)))
        elif task == runtime.INFRA:
            rows = [dict(row, task=task) for row in native()[1:3]]
            if scenario in ('class', 'both', 'incomplete'):
                rows[0]['duration_ms'] += 1
                rows[1]['tests'] += 3
                rows.append(dict(rows[0], name='Second'))
            if scenario == 'incomplete':
                rows.pop(1)
            write(directory / 'python.jsonl', rows)
        else:
            records.extend(dict(row, task=task) for row in native()[1:3])
    if scenario in ('run', 'both', 'incomplete'):
        records[1]['end'] = 460 * SECOND
    write(directory / 'gradle.jsonl', records)
    return 7 if scenario == 'failed' else 0


class QueueHistoryTest(unittest.TestCase):
    def test_pr_starts_local_work_then_shorter_container_tests_from_selected_classes(self):
        prefix = 'io.fleak.zephflow.lib.'
        local = [prefix + 'metric.SplunkMetricSenderTest',
                 prefix + 'commands.fssource.FsSourceCommandResumeTest']
        containers = [prefix + 'dlq.S3DlqWriterStorageTest',
                      prefix + 'commands.s3.BatchS3FlusherDeliveryTest']
        times = {local[0]: 10, local[1]: 15, containers[0]: 20, containers[1]: 25,
                 'Long': 50, 'Short': 5}
        self.assertEqual(['Long', *reversed(containers), *reversed(local), 'Short'],
                         test_queue.ordered_classes(list(times), times))
        for first, second in [(local, containers), (local, []), ([], containers), ([], [])]:
            order = test_queue.ordered_classes(['Short', *second, 'Long', *first], times, pr=True)
            self.assertEqual([*reversed(first), *reversed(second), 'Long', 'Short'], order)
        self.assertCountEqual([0] * 5 + [1] * 5, test_queue.PR_PRIORITY.values())

    def setUp(self):
        # Keep simulated cache hits and misses out of the real PR queue log.
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.config = dict(task=runtime.QUEUE, workers=5, max_heap='512m')
        self.result = dict(self.config, success=True, selected_classes=2, completed_classes=2)
        self.seed = {'Long': 22, 'Short': 2, 'Deleted': 99}
        self.selected = ['Long', 'New', 'Short']
        self.output = self.directory / 'queue-times.json'
        self.input = self.directory / 'prior-0.json'

    def read(self):
        return queue_history.estimates(self.directory, self.config, self.selected, self.seed)

    def test_next_build_learns_actual_times_and_keeps_discovery_authoritative(self):
        self.assertEqual({'Long': 22, 'New': 12, 'Short': 2}, self.read())
        queue_history.save(self.directory, self.result, {'Long': 8, 'Removed': 50})
        self.assertEqual({'Long': 8, 'Removed': 50},
                         json.loads(self.output.read_text())['durations_seconds'])
        self.output.replace(self.input)
        self.assertEqual({'Long': 8, 'New': 5, 'Short': 2}, self.read())
        self.assertEqual(['Long', 'New', 'Short'], test_queue.ordered_classes(self.selected, self.read()))

    def test_failed_or_partial_queues_cannot_publish(self):
        queue_history.save(self.directory, dict(self.result, success=False), {'A': 1, 'B': 2})
        queue_history.save(self.directory, self.result, {'A': 1})
        queue_history.save(self.directory, dict(self.result, selected_classes=3), {'A': 1, 'B': 2})
        self.assertFalse(self.output.exists())

    def test_corrupt_or_incompatible_history_uses_the_seed(self):
        baseline = self.read()
        valid = dict(self.result, durations_seconds={'Long': 7, 'Short': 3})
        invalid = [dict(valid, **change) for change in (
            dict(success=False), dict(task=':other:test'), dict(workers=99), dict(max_heap='1g'),
            dict(selected_classes=3), dict(completed_classes=1), dict(durations_seconds=['x', 'y']))]
        for value in (True, -3, '1', None, float('inf'), float('nan')):
            invalid.append(dict(valid, durations_seconds={'Long': 1, 'Short': value}))
        for raw in [json.dumps(item) for item in invalid] + [
                '{', '[]', 'x' * (queue_history.MAX_BYTES + 1),
                json.dumps(valid).replace('"Long": 7', '"Long": 9, "Long": 7')]:
            self.input.write_text(raw)
            self.assertEqual(baseline, self.read())

    def test_uses_median_of_recent_observations_per_class(self):
        for i, seconds in enumerate([8, 41, 5]):
            sample = dict(self.result, durations_seconds={'Long': seconds, 'Short': 2})
            (self.directory / f'prior-{i}.json').write_text(json.dumps(sample))
        self.assertEqual({'Long': 8, 'New': 5, 'Short': 2}, self.read())

    @staticmethod
    def archive(filename):
        data = io.BytesIO()
        with ZipFile(data, 'w') as archive:
            archive.writestr(filename, 'data')
        return data.getvalue()

    def test_restore_reads_only_an_expected_pr_artifact(self):
        items = [dict(id=i, expired=False, size_in_bytes=200,
                      workflow_run=dict(id=i, head_repository_id=repo))
                 for i, repo in enumerate([101, 100, 100, 100, 100])]
        replies = {
            'artifacts?name=pr-queue-times-v1&per_page=5': json.dumps(dict(artifacts=items)),
            'runs/1': json.dumps(dict(event='push', path='.github/workflows/publish.yml')),
            'runs/2': json.dumps(dict(event='pull_request', path='other')),
            'runs/3': json.dumps(dict(event='pull_request', path='.github/workflows/publish.yml')),
            'runs/4': json.dumps(dict(event='pull_request', path='.github/workflows/publish.yml')),
            'artifacts/3/zip': self.archive('../queue-times.json'),
            'artifacts/4/zip': self.archive('queue-times.json'),
        }
        with patch.dict('os.environ', GITHUB_REPOSITORY_ID='100'), \
                patch.object(restore_queue_history, 'api', side_effect=replies.__getitem__) as api:
            restore_queue_history.restore(self.directory)
        self.assertEqual(['data'], [p.read_text() for p in self.directory.iterdir()])
        self.assertCountEqual([c.args[0] for c in api.call_args_list], replies)

    def test_restore_tolerates_unavailable_history(self):
        with patch.object(restore_queue_history, 'api', side_effect=OSError):
            restore_queue_history.restore(self.directory)
        self.assertEqual([], list(self.directory.iterdir()))


class RuntimeTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name) / 'current'
        self.directory.mkdir()
        self.events = self.directory / 'gradle.jsonl'
        output = contextlib.redirect_stdout(io.StringIO())
        output.__enter__()
        self.addCleanup(output.__exit__, None, None, None)

    def evaluate(self, records):
        write(self.events, records)
        return runtime.evaluate(self.directory, {TASK})

    def test_target_is_advisory_for_every_class(self):
        records = native(44999.999)
        for index in range(22):
            records[-2]['tests'] += 3
            records.insert(1, dict(records[1], name=f'Near{index}', duration_ms=45000 + index))
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(([], []), self.evaluate(records))
        self.assertEqual(22, output.getvalue().count('(target <45s missed)'))
        self.assertIn('Near0 45.000000s', output.getvalue())

    def test_exact_limits_overlap_containment_and_gaps(self):
        self.assertEqual(([], []), self.evaluate(native()))
        self.assertEqual(600, runtime.active_seconds([
            (500 * SECOND, 700 * SECOND), (50 * SECOND, 100 * SECOND),
            (0, 300 * SECOND), (200 * SECOND, 400 * SECOND)]))
        for records in [native(60000.001), native(end=450 * SECOND + 1)]:
            errors, violations = self.evaluate(records)
            self.assertFalse(errors)
            self.assertEqual(1, len(violations))

    def test_incomplete_cached_duplicate_and_invalid_measurements(self):
        records = native()
        for bad in [records[:index] + records[index+1:] for index in range(len(records))] + [
                records + [records[1]], records + [records[-1]],
                records[:-1] + [dict(records[-1], end=-1)],
                records[:-1] + [dict(records[-1], skipped=True, reason='FROM-CACHE')],
                records[:-1] + [dict(records[-1], skipped=True, reason='UP-TO-DATE')],
                native(-1), native(None), native(float('nan')), native(float('inf'))]:
            with self.subTest(bad=bad):
                self.assertTrue(self.evaluate(bad)[0])
        records[0]['tasks'].append(':empty:test')
        self.assertTrue(self.evaluate(records)[0])
        records.append(dict(kind='task', task=':empty:test', skipped=True,
                            failed=False, reason='NO-SOURCE'))
        self.assertEqual(([], []), self.evaluate(records))
        for index in (0, len(records)):
            evidence = [dict(row, task=':empty:test') for row in native(62000)[1:3]]
            errors, violations = self.evaluate(records[:index] + evidence + records[index:])
            self.assertIn('NO-SOURCE', str(errors))
            self.assertIn(':empty:test Example', str(violations))

    def test_python_class_includes_its_own_setup_teardown_and_cleanup(self):
        elapsed = []
        rows = []

        class First(unittest.TestCase):
            @classmethod
            def setUpClass(cls):
                elapsed.append(2)
                cls.addClassCleanup(elapsed.append, 3)

            def test_case(self):
                elapsed.append(5)

            @classmethod
            def tearDownClass(cls):
                elapsed.append(7)

        class Second(unittest.TestCase):
            def test_case(self):
                elapsed.append(11)

            @classmethod
            def tearDownClass(cls):
                elapsed.append(13)

        def record(kind, tests, **fields):
            rows.append((fields['name'].split('.')[-1], tests, fields['duration_ms']))

        loader = runtime.timed_loader(record, lambda: sum(elapsed) * 1_000_000)
        suite = loader.suiteClass(loader.loadTestsFromTestCase(case) for case in (First, Second))
        result = suite.run(unittest.TestResult())
        self.assertTrue(result.wasSuccessful())
        self.assertEqual([('First', 1, 17), ('Second', 1, 24)], rows)

    def test_class_duration_must_fit_its_own_task(self):
        self.assertEqual(([], []), self.evaluate(native(1001, SECOND)))
        errors, violations = self.evaluate(native(50000, SECOND))
        self.assertIn('Example lasted longer than its task', str(errors))
        self.assertFalse(violations)
        errors, violations = self.evaluate(native(61000, SECOND))
        self.assertTrue(errors)
        self.assertIn('Example', violations[0])

    def test_known_duration_survives_missing_count(self):
        records = native(61000)
        del records[1]['tests']
        errors, violations = self.evaluate(records)
        self.assertIn('invalid test count', str(errors))
        self.assertIn('Example', violations[0])

    def test_python_classes_and_task_contribute_to_both_limits(self):
        task = runtime.INFRA
        records = [dict(record, task=task) for record in native(61000, 460 * SECOND)]
        records[0]['tasks'] = [task]
        write(self.events, [records[0], records[-1]])
        write(self.directory / 'python.jsonl', records[1:3])
        errors, violations = runtime.evaluate(self.directory, {task})
        self.assertFalse(errors)
        self.assertEqual(2, len(violations))

    def test_queue_reconciles_copies_and_recovers_partial_evidence(self):
        queue = runtime.QUEUE
        run = self.directory / 'runs' / self.directory.name
        run.mkdir(parents=True)
        pointer = self.directory / 'queue-path'
        pointer.write_text(str(run))
        assignment = dict(event='assign', worker=1, request=0, class_name='Slow')
        done = dict(assignment, event='done', task=queue, duration_ms=61000, tests=1)
        write(run / 'timeline.jsonl', [assignment, done])
        write(self.events, [dict(kind='graph', tasks=[queue]),
                            dict(kind='task', task=queue, start=0, end=200 * SECOND,
                                 failed=False, skipped=False)])
        errors, violations = runtime.evaluate(self.directory, {queue})
        self.assertTrue(errors)
        self.assertIn('Slow', violations[0])
        (run / 'order.json').write_text('["Slow", "Lost"]')
        partial, slow = runtime.evaluate(self.directory, {queue})
        self.assertIn('missing assignment for Lost', str(partial))
        self.assertIn('result.json', str(partial))
        self.assertEqual(violations, slow)
        write(run / 'classes.jsonl', [done])
        (run / 'order.json').write_text('["Slow"]')
        (run / 'result.json').write_text(json.dumps(dict(
            task=queue, success=True, selected_classes=1, completed_classes=1, tests=1)))
        self.assertEqual(([], violations), runtime.evaluate(self.directory, {queue}))
        for duration in (True, False):
            write(run / 'timeline.jsonl', [assignment, dict(done, duration_ms=int(duration))])
            write(run / 'classes.jsonl', [dict(done, duration_ms=duration)])
            errors, _ = runtime.evaluate(self.directory, {queue})
            self.assertIn('invalid class measurement for Slow', str(errors))
        write(run / 'timeline.jsonl', [assignment, done])
        for invalid in [[], [done, done], [dict(done, worker=2)], [dict(done, duration_ms=1)]]:
            write(run / 'classes.jsonl', invalid)
            self.assertTrue(runtime.evaluate(self.directory, {queue})[0])
        write(run / 'classes.jsonl', [done])
        (run / 'order.json').write_text('["Slow", "Lost"]')
        self.assertIn('missing assignment for Lost', str(runtime.evaluate(self.directory, {queue})[0]))
        (run / 'order.json').write_text('["Slow"]')
        for count in (None, 0, 2):
            (run / 'result.json').write_text(json.dumps(dict(
                task=queue, success=True, selected_classes=1, completed_classes=1, tests=count)))
            self.assertTrue(runtime.evaluate(self.directory, {queue})[0])
        pointer.write_text(str(run.parent / 'old'))
        self.assertIn('stale', str(runtime.evaluate(self.directory, {queue})[0]))

    def test_command_exit_and_all_diagnostics(self):
        policy_exit = 1
        for scenario, expected in [('ok', 0), ('failed', 7), ('incomplete', 1),
                                   ('missing', 1),
                                   ('class', policy_exit), ('run', policy_exit), ('both', policy_exit),
                                   ('golden-ok', 0), ('golden-both', policy_exit)]:
            with self.subTest(scenario=scenario):
                environment = dict(os.environ, GITHUB_ACTIONS='true')
                if scenario == 'class':
                    environment.pop('GITHUB_ACTIONS')
                invocation = 'golden' if scenario.startswith('golden-') else 'build'
                # Both programs are local scripts run by this interpreter with fixed fixture names.
                # nosemgrep: python.lang.security.audit.dangerous-subprocess-use-audit.dangerous-subprocess-use-audit
                result = subprocess.run(  # nosec B603
                    [sys.executable, '-B', runtime.__file__, invocation,
                     sys.executable, '-B', __file__, '--fixture', scenario],
                    capture_output=True, text=True, shell=False, env=environment)
                self.assertEqual(expected, result.returncode, result.stderr)
                overrun = scenario in ('class', 'run', 'both', 'incomplete', 'golden-both')
                heading = 'TEST RUNTIME LIMIT EXCEEDED'
                self.assertEqual(int(overrun), result.stderr.count(heading))
                self.assertEqual(int(overrun and 'GITHUB_ACTIONS' in environment),
                                 result.stdout.count('::error title=Test runtime limit exceeded::'))
                if overrun:
                    border = '=' * 84
                    self.assertIn(
                        f'\n{border}\n{heading}\n{border}\n'
                        'Each test class has a 60-second limit.\n'
                        'We optimized for a 45-second target to leave 15 seconds of headroom.\n'
                        'Only times above 60 seconds fail the per-class check.\n\n'
                        'Test runtime: ', result.stderr)
                    self.assertTrue(result.stderr.endswith(
                        '\n\nThese limits already include generous headroom.\n'
                        '1. Find and optimize the slow tests before proposing a higher limit.\n'
                        '2. No one may raise a limit without team agreement.\n'
                        '3. Report every change to test runtime metrics or limits to @engineering on Slack.\n'
                        f'{border}\n\n'), result.stderr)
                if scenario == 'missing':
                    self.assertIn('Missing test task graph', result.stderr)
                if scenario == 'golden-both':
                    self.assertIn(':lib:goldenTest Example', result.stderr)
                    self.assertIn('exceeds 450s', result.stderr)
                if scenario in ('both', 'incomplete'):
                    for problem in ['Example', 'Second', '460.']:
                        self.assertIn(problem, result.stderr)
                if scenario == 'incomplete':
                    self.assertIn('incomplete class timings', result.stderr)

    def test_malformed_line_does_not_hide_overruns(self):
        write(self.events, native(65000))
        self.events.write_bytes(b'\xff\n' + self.events.read_bytes() + b'{"kind":')
        errors, violations = runtime.evaluate(self.directory, {TASK})
        self.assertTrue(errors)
        self.assertIn('Example', violations[0])


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == '--fixture':
        sys.exit(fixture_command(sys.argv[2]))
    unittest.main()
