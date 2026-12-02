"""Measure larger streaming joins in fresh workers, then verify every output row."""

import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import platform
import resource
import statistics
import subprocess
import sys
from tempfile import TemporaryDirectory

from .join import join_csv


CASES = ('memory', 'forced', 'automatic')
HEADER = ['left.id', 'left.value', 'right.code', 'right.payload']
MIB = 1024 * 1024


def payload(side, number):
    return side + ',é\n' + str(number) + ':' + 'x' * 48


def write_inputs(root, rows):
    # Opposite orders are bijections for every row count; neither input is sorted.
    for side, header in (('left', ('id', 'value')), ('right', ('code', 'payload'))):
        with (root / (side + '.csv')).open('w', encoding='utf-8', newline='') as stream:
            writer = csv.writer(stream)
            writer.writerow(header)
            for index in range(rows):
                number = (index + rows // 2) % rows
                if side == 'right':
                    number = rows - 1 - number
                writer.writerow((str(number), payload(side, number)))


def verify_output(path, rows):
    # The fixture has exactly one match per key. A bit per key detects missing
    # and duplicate pairs without materializing either input or an output oracle.
    seen = bytearray((rows + 7) // 8)
    count = 0
    with path.open(encoding='utf-8', newline='') as stream:
        reader = csv.reader(stream, strict=True)
        if next(reader, None) != HEADER:
            raise RuntimeError('benchmark output header differs from reference')
        for row in reader:
            if len(row) != 4:
                raise RuntimeError('benchmark output has wrong field count')
            try:
                number = int(row[0])
            except ValueError as error:
                raise RuntimeError('benchmark output has invalid key') from error
            if not 0 <= number < rows or row != [str(number), payload('left', number),
                                                str(number), payload('right', number)]:
                raise RuntimeError('benchmark output differs from reference')
            byte, bit = divmod(number, 8)
            mask = 1 << bit
            if seen[byte] & mask:
                raise RuntimeError('benchmark output repeats a pair')
            seen[byte] |= mask
            count += 1
    if count != rows:
        raise RuntimeError('benchmark output is missing pairs')
    return count


def file_digest(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def run_sample(case, rows, memory_limit, spill_limit):
    with TemporaryDirectory(prefix='spilljoin-benchmark-') as directory:
        root = Path(directory)
        write_inputs(root, rows)
        inputs = {side: {'bytes': (root / (side + '.csv')).stat().st_size,
                         'sha256': file_digest(root / (side + '.csv'))}
                  for side in ('left', 'right')}
        limit = spill_limit if case == 'automatic' else memory_limit
        metrics = {}
        count = join_csv(root / 'left.csv', root / 'right.csv', root / 'joined.csv',
                         'id', 'code', build_limit=limit, force_spill=case == 'forced',
                         scratch_dir=root, metrics=metrics)
        # The verifier and its bitset are allocated only after this sample.
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        rss_bytes = int(rss if sys.platform == 'darwin' else rss * 1024)
        if metrics['spilled'] != (case != 'memory'):
            raise RuntimeError('budgets did not exercise the requested benchmark path')
        if count != rows or metrics['output_rows'] != rows:
            raise RuntimeError('benchmark row count differs from reference')
        if metrics['retained_peak_bytes'] > limit:
            raise RuntimeError('benchmark retained estimate exceeded the budget')
        verify_output(root / 'joined.csv', rows)
        if list(root.glob('.spilljoin-*')):
            raise RuntimeError('benchmark left temporary files behind')
        return {'case': case, 'rows_per_input': rows, 'build_limit_bytes': limit,
                'inputs': inputs, 'output_bytes': (root / 'joined.csv').stat().st_size,
                'peak_rss_bytes': rss_bytes, 'verified': True, 'metrics': metrics}


def summarize(results):
    summaries = {}
    for case in CASES:
        samples = [result for result in results if result['case'] == case]
        values = {'elapsed_seconds': [row['metrics']['elapsed_seconds'] for row in samples],
                  'peak_rss_bytes': [row['peak_rss_bytes'] for row in samples]}
        summaries[case] = {
            name: {'median': statistics.median(series), 'min': min(series), 'max': max(series)}
            for name, series in values.items()}
    return summaries


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rows', type=int, default=100000)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--memory-limit-mib', type=int, default=128)
    parser.add_argument('--spill-limit-mib', type=int, default=1)
    parser.add_argument('--revision', default=None, help='source commit, when known')
    parser.add_argument('--environment-note', default='', help='machine and filesystem details')
    parser.add_argument('--worker', choices=CASES, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not 4096 <= args.rows <= 1000000 or not 1 <= args.repeats <= 10:
        parser.error('rows must be 4096..1000000 and repeats must be 1..10')
    if not 1 <= args.spill_limit_mib < args.memory_limit_mib <= 4096:
        parser.error('budgets must satisfy 1 <= spill < memory <= 4096 MiB')
    if args.revision is not None and (len(args.revision) != 40 or
                                    any(c not in '0123456789abcdef' for c in args.revision)):
        parser.error('revision must be a lowercase 40-character commit SHA')
    if sys.platform not in ('darwin', 'linux'):
        parser.error('RSS measurement supports macOS and Linux')
    if args.worker:
        print(json.dumps(run_sample(args.worker, args.rows, args.memory_limit_mib * MIB,
                                    args.spill_limit_mib * MIB), sort_keys=True))
        return
    results = []
    for repeat in range(1, args.repeats + 1):
        for case in CASES:
            worker = subprocess.run(
                [sys.executable, '-B', '-m', 'spilljoin.benchmark', '--worker', case,
                 '--rows', str(args.rows), '--memory-limit-mib', str(args.memory_limit_mib),
                 '--spill-limit-mib', str(args.spill_limit_mib)],
                check=True, capture_output=True, text=True)
            result = json.loads(worker.stdout)
            result['repeat'] = repeat
            results.append(result)
    source = Path(__file__).parent
    print(json.dumps({'schema_version': 1, 'python': sys.version,
                      'platform': platform.platform(), 'machine': platform.machine(),
                      'processor': platform.processor(), 'logical_cpus': os.cpu_count(),
                      'revision': args.revision,
                      'source_sha256': {name: file_digest(source / name)
                                        for name in ('join.py', 'benchmark.py')},
                      'environment_note': args.environment_note,
                      'cache_conditions': 'freshly written inputs; caches not dropped',
                      'results': results, 'summary': summarize(results)}, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
