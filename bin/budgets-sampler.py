#!/usr/bin/env python3
"""Samples the engine's per-worker budgets files while a run lasts.

Usage: budgets-sampler.py <engine dir> <outdir> [--interval 15] [--full-every 15]
Every --interval seconds it writes to <outdir>/budgets.tsv one row per used entry of every budgets<N> file found below the engine
directory: epoch ms, file, entry index, id, remaining, watchers. A budgets file is a memory-mapped array of 64-byte entries whose
first three little-endian int64 are id (0 = unused), remaining and watchers; it can be read while Zilla runs. It stops when
<outdir>/stop exists. bin/budgets-summary.py reads the series.
With --interval 1 --full-every 15 (the fine recorder) a full scan of every file is written every 15 s and, in between, only the produce budgets (the entries
whose remaining was above 100 MB in the first scan, one per worker) are read, 24 bytes each at their known offsets, so a one second series costs
32 small reads a second instead of a scan of every budgets file.
"""
import argparse
import os
import struct
import time


def entries(engine_dir):
    paths = sorted(os.path.join(root, f) for root, _, files in os.walk(engine_dir) for f in files if f.startswith('budgets'))
    for path in paths:
        try:
            data = open(path, 'rb').read()
        except OSError:
            continue
        for offset in range(0, len(data) - 23, 64):
            budget_id, remaining, watchers = struct.unpack_from('<qqq', data, offset)
            if budget_id != 0:
                yield os.path.basename(path), offset // 64, budget_id, remaining, watchers


def tracked_entries(engine_dir, rows):
    """{(path, index): id} of the entries whose remaining is above 100 MB: the produce budgets, one per worker."""
    paths = {os.path.basename(path): path for path in
             (os.path.join(root, f) for root, _, files in os.walk(engine_dir) for f in files if f.startswith('budgets'))}
    return {(paths[name], idx): budget_id for name, idx, budget_id, remaining, _ in rows if remaining > 100_000_000 and name in paths}


def read_entry(path, index, budget_id):
    try:
        with open(path, 'rb') as f:
            data = os.pread(f.fileno(), 24, index * 64)
        entry_id, remaining, watchers = struct.unpack('<qqq', data)
        return (os.path.basename(path), index, entry_id, remaining, watchers) if entry_id == budget_id else None
    except (OSError, struct.error):
        return None


def main():
    p = argparse.ArgumentParser()
    p.add_argument('engine_dir')
    p.add_argument('outdir')
    p.add_argument('--interval', type=float, default=15.0)
    p.add_argument('--full-every', type=float, default=0.0, help='seconds between full scans; 0 = every sample is a full scan')
    a = p.parse_args()
    os.makedirs(a.outdir, exist_ok=True)
    stop = os.path.join(a.outdir, 'stop')
    tracked = {}
    last_full = 0.0
    with open(os.path.join(a.outdir, 'budgets.tsv'), 'a', buffering=1) as series:
        while not os.path.exists(stop):
            started = time.time()
            if not tracked or not a.full_every or started - last_full >= a.full_every:
                rows = list(entries(a.engine_dir))
                last_full = started
                if a.full_every and not tracked:
                    tracked = tracked_entries(a.engine_dir, rows)
            else:
                rows = [r for r in (read_entry(path, idx, bid) for (path, idx), bid in tracked.items()) if r]
            for row in rows:
                series.write(f'{int(started * 1000)}\t' + '\t'.join(str(v) for v in row) + '\n')
            time.sleep(max(0.0, a.interval - (time.time() - started)))


if __name__ == '__main__':
    main()
