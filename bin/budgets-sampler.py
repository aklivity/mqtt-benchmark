#!/usr/bin/env python3
"""Samples the engine's per-worker budgets files while a run lasts.

Usage: budgets-sampler.py <engine dir> <outdir> [--interval 15]
Every --interval seconds it writes to <outdir>/budgets.tsv one row per used entry of every budgets<N> file found below the engine
directory: epoch ms, file, entry index, id, remaining, watchers. A budgets file is a memory-mapped array of 64-byte entries whose
first three little-endian int64 are id (0 = unused), remaining and watchers; it can be read while Zilla runs. It stops when
<outdir>/stop exists. bin/budgets-summary.py reads the series.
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


def main():
    p = argparse.ArgumentParser()
    p.add_argument('engine_dir')
    p.add_argument('outdir')
    p.add_argument('--interval', type=float, default=15.0)
    a = p.parse_args()
    os.makedirs(a.outdir, exist_ok=True)
    stop = os.path.join(a.outdir, 'stop')
    with open(os.path.join(a.outdir, 'budgets.tsv'), 'a', buffering=1) as series:
        while not os.path.exists(stop):
            started = time.time()
            for row in entries(a.engine_dir):
                series.write(f'{int(started * 1000)}\t' + '\t'.join(str(v) for v in row) + '\n')
            time.sleep(max(0.0, a.interval - (time.time() - started)))


if __name__ == '__main__':
    main()
