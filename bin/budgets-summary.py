#!/usr/bin/env python3
"""Summary of the produce budgets that bin/budgets-sampler.py recorded for a run.

Usage: budgets-summary.py <run-dir> [--capacity <total cache.produce.capacity bytes>] [--workers 32] [--claim-bytes <bytes per segment>]
Without --capacity the produce budgets are found by their value in the first sample (the largest value above 100 MB that every worker has).
Reads budgets.tsv from <run-dir>/recorder-broker.tgz. The produce budgets are the entries whose first remaining equals
capacity / workers (default capacity: Long.MAX_VALUE) and that exist in every worker's file; the other budgets are per-stream credit.
Prints, per budgets file: the first and last remaining, the lowest remaining, the claimed bytes (first - lowest), claimed segments when
--claim-bytes is given (the claim size is the first drop after the first produce stream opens, see the notes), and the highest watchers.
"""
import argparse
import tarfile
import os

LONG_MAX = (1 << 63) - 1


def read_series(run):
    rows = []
    with tarfile.open(os.path.join(run, 'recorder-broker.tgz')) as tar:
        for member in tar.getmembers():
            if member.name.endswith('budgets.tsv'):
                for line in tar.extractfile(member).read().decode().splitlines():
                    p = line.split('\t')
                    if len(p) == 6:
                        rows.append((int(p[0]), p[1], int(p[2]), int(p[3]), int(p[4]), int(p[5])))
    return rows


def detect_capacity(rows, workers):
    """Total capacity from the first sample: the most common remaining above 100 MB in it times the workers (None when there is none)."""
    if not rows:
        return None
    first = min(r[0] for r in rows)
    common = {}
    for r in rows:
        if r[0] == first and r[4] > 100_000_000:
            common[r[4]] = common.get(r[4], 0) + 1
    return max(common, key=lambda k: (common[k], k)) * workers if common else None


def produce_series(rows, capacity, workers):
    """{(file, idx, id): [(t, remaining, watchers)]} of the entries that start at capacity / workers."""
    expected = capacity // workers
    series = {}
    for t, f, idx, budget_id, remaining, watchers in rows:
        series.setdefault((f, idx, budget_id), []).append((t, remaining, watchers))
    return {k: v for k, v in series.items() if v[0][1] == expected}


def main():
    p = argparse.ArgumentParser()
    p.add_argument('run')
    p.add_argument('--capacity', type=int, default=0)
    p.add_argument('--workers', type=int, default=32)
    p.add_argument('--claim-bytes', type=int, default=0)
    a = p.parse_args()
    rows = read_series(a.run)
    capacity = a.capacity or detect_capacity(rows, a.workers) or LONG_MAX
    found = produce_series(rows, capacity, a.workers)
    if not found:
        print('no produce budget at capacity / workers =', capacity // a.workers, '(a build without the produce budget, or another capacity)')
    for (f, idx, budget_id), points in sorted(found.items()):
        first, last = points[0][1], points[-1][1]
        low = min(r for _, r, _ in points)
        claimed = first - low
        segments = f' ~{claimed / a.claim_bytes:.1f} segments' if a.claim_bytes else ''
        print(f'{f} idx={idx} id={budget_id:#x}: first {first} last {last} lowest {low} claimed(max) {claimed}{segments} '
              f'watchers(max) {max(w for _, _, w in points)} samples {len(points)}')


if __name__ == '__main__':
    main()
