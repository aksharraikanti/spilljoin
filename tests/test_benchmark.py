import csv
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from spilljoin.benchmark import HEADER, payload, verify_output


class BenchmarkTests(unittest.TestCase):
    def test_fresh_workers_verify_larger_inputs_and_budget_paths(self):
        result = subprocess.run(
            [sys.executable, '-B', '-m', 'spilljoin.benchmark', '--rows', '4096',
             '--repeats', '2', '--revision', 'a' * 40],
            check=True, capture_output=True, text=True)
        report = json.loads(result.stdout)
        self.assertEqual(report['schema_version'], 1)
        self.assertEqual(report['revision'], 'a' * 40)
        self.assertEqual(set(report['source_sha256']), {'join.py', 'benchmark.py'})
        for digest in report['source_sha256'].values():
            self.assertRegex(digest, r'^[0-9a-f]{64}$')
        self.assertEqual(len(report['results']), 6)
        reference = report['results'][0]['inputs']
        for repeat in (1, 2):
            cases = {row['case']: row for row in report['results'] if row['repeat'] == repeat}
            self.assertEqual(set(cases), {'memory', 'forced', 'automatic'})
            for case, sample in cases.items():
                self.assertTrue(sample['verified'])
                self.assertEqual(sample['inputs'], reference)
                self.assertEqual(sample['metrics']['output_rows'], 4096)
                self.assertGreater(sample['output_bytes'], 0)
                self.assertGreater(sample['peak_rss_bytes'], 0)
                self.assertEqual(sample['metrics']['spilled'], case != 'memory')
                self.assertLessEqual(sample['metrics']['retained_peak_bytes'],
                                     sample['build_limit_bytes'])
                for field in ('scratch_read_bytes', 'scratch_written_bytes'):
                    if case == 'memory':
                        self.assertEqual(sample['metrics'][field], 0)
                    else:
                        self.assertGreater(sample['metrics'][field], 0)
        for case in report['summary']:
            for field in ('peak_rss_bytes', 'elapsed_seconds'):
                series = report['summary'][case][field]
                self.assertLessEqual(series['min'], series['median'])
                self.assertLessEqual(series['median'], series['max'])

    def test_verifier_rejects_corruption_and_missing_or_duplicate_pairs(self):
        rows = [[str(i), payload('left', i), str(i), payload('right', i)] for i in range(9)]
        with TemporaryDirectory() as directory:
            output = Path(directory) / 'joined.csv'

            def write(header, values):
                with output.open('w', encoding='utf-8', newline='') as stream:
                    csv.writer(stream).writerows([header, *values])

            write(HEADER, rows[::-1])
            self.assertEqual(verify_output(output, 9), 9)
            for header, values in ((['bad'], rows), (HEADER, rows[:-1]),
                                   (HEADER, rows + rows[:1]),
                                   (HEADER, [rows[0], *rows[:-1]]),
                                   (HEADER, [['0', 'corrupt', '0', payload('right', 0)], *rows[1:]]),
                                   (HEADER, [['99', 'x', '99', 'y'], *rows[1:]]),
                                   (HEADER, [['bad', 'x', 'bad', 'y'], *rows[1:]]),
                                   (HEADER, [['0'], *rows[1:]])):
                with self.subTest(header=header, first=values[0]):
                    write(header, values)
                    with self.assertRaises(RuntimeError):
                        verify_output(output, 9)

    def test_cli_rejects_invalid_sizes_budgets_and_revision(self):
        for arguments in (['--rows', '4095'], ['--rows', '1000001'], ['--repeats', '0'],
                          ['--repeats', '11'], ['--spill-limit-mib', '0'],
                          ['--memory-limit-mib', '1'], ['--revision', 'unknown']):
            result = subprocess.run([sys.executable, '-B', '-m', 'spilljoin.benchmark', *arguments],
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, 2)
            self.assertEqual(result.stdout, '')

    def test_worker_rejects_a_budget_that_misses_automatic_spill(self):
        result = subprocess.run(
            [sys.executable, '-B', '-m', 'spilljoin.benchmark', '--worker', 'automatic',
             '--rows', '4096', '--spill-limit-mib', '64'], capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('budgets did not exercise', result.stderr)
        self.assertEqual(result.stdout, '')
