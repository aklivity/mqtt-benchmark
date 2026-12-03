#!/usr/bin/env python3
"""Samples every engine worker thread of a process at a fine interval (default 100 ms).

Usage: record-threads.py <out dir> [--interval-ms 100] [--match ZillaMain] [--prefix engine/worker]
Finds the process whose command line contains --match, takes the threads whose name starts with --prefix in thread id order (the engine creates worker 0, 1, 2
in order, so the rank is the worker number; the kernel cuts thread names to 15 characters, so the names alone cannot tell worker 10 to 19 apart) and writes
<out dir>/threads-100ms.tsv (the interval is in the file name only by default) until <out dir>/stop exists:
  t_ms rank tid oncpu_ns runq_wait_ns slices vol_cs invol_cs
oncpu_ns, runq_wait_ns and slices are the cumulative /proc/<pid>/task/<tid>/schedstat figures (time on a cpu, time ready but not on a cpu, number of runs);
vol_cs and invol_cs the cumulative voluntary and involuntary context switches of /proc/<pid>/task/<tid>/status. t_ms is the host wall clock in milliseconds
at the start of each pass over the threads, the same clock as the packet capture time stamps taken on the host. Reads only /proc.
"""
import argparse
import os
import sys
import time


def find_pid(match, proc='/proc'):
    for name in sorted(os.listdir(proc), key=lambda n: (not n.isdigit(), int(n) if n.isdigit() else 0)):
        if name.isdigit():
            try:
                with open(f'{proc}/{name}/cmdline', 'rb') as f:
                    if match.encode() in f.read():
                        return int(name)
            except OSError:
                continue
    return None


def worker_tids(pid, prefix, proc='/proc'):
    tids = []
    for name in os.listdir(f'{proc}/{pid}/task'):
        try:
            with open(f'{proc}/{pid}/task/{name}/comm') as f:
                if f.read().startswith(prefix):
                    tids.append(int(name))
        except OSError:
            continue
    return sorted(tids)


def parse_schedstat(text):
    oncpu, runq, slices = text.split()[:3]
    return int(oncpu), int(runq), int(slices)


def parse_switches(text):
    vol = invol = 0
    for line in text.splitlines():
        if line.startswith('voluntary_ctxt_switches:'):
            vol = int(line.split()[1])
        elif line.startswith('nonvoluntary_ctxt_switches:'):
            invol = int(line.split()[1])
    return vol, invol


def sample(pid, tids, t_ms, proc='/proc'):
    """The rows of one pass: [(t_ms, rank, tid, oncpu_ns, runq_wait_ns, slices, vol_cs, invol_cs)]; a thread that is gone is left out."""
    rows = []
    for rank, tid in enumerate(tids):
        try:
            with open(f'{proc}/{pid}/task/{tid}/schedstat') as f:
                stat = parse_schedstat(f.read())
            with open(f'{proc}/{pid}/task/{tid}/status') as f:
                switches = parse_switches(f.read())
        except (OSError, ValueError):
            continue
        rows.append((t_ms, rank, tid) + stat + switches)
    return rows


def run(out_dir, interval_ms, match, prefix, proc='/proc'):
    os.makedirs(out_dir, exist_ok=True)
    pid = None
    while pid is None and not os.path.exists(f'{out_dir}/stop'):
        pid = find_pid(match, proc)
        if pid is None:
            time.sleep(0.5)
    tids = worker_tids(pid, prefix, proc) if pid else []
    step = interval_ms / 1000.0
    with open(f'{out_dir}/threads-100ms.tsv', 'w') as f:
        f.write(f'# pid {pid} interval_ms {interval_ms}\n# t_ms\trank\ttid\toncpu_ns\trunq_wait_ns\tslices\tvol_cs\tinvol_cs\n')
        due = time.monotonic()
        while not os.path.exists(f'{out_dir}/stop'):
            for row in sample(pid, tids, int(time.time() * 1000), proc):
                f.write('\t'.join(map(str, row)) + '\n')
            due += step
            time.sleep(max(0.0, due - time.monotonic()))
            if time.monotonic() - due > 1.0:
                due = time.monotonic()
    open(f'{out_dir}/done', 'w').close()


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('out_dir')
    p.add_argument('--interval-ms', type=int, default=100)
    p.add_argument('--match', default='ZillaMain')
    p.add_argument('--prefix', default='engine/worker')
    a = p.parse_args()
    run(a.out_dir, a.interval_ms, a.match, a.prefix)


if __name__ == '__main__':
    sys.exit(main())
