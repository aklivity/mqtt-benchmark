#!/usr/bin/env python3
"""Per-worker CPU and run-queue wait by the phase of the second, from the 100 ms thread sampler (bin/record-threads.py).

Usage: thread-phase.py <run dir>... [--window run|capture] [--slow-ms 50] [--arrival-share a0,a1,...,a9]
Reads threads100/threads-100ms.tsv from recorder-broker.tgz of each run dir. Per worker and sample interval (70-140 ms) it takes the CPU % (on-CPU time over
the interval), the run-queue wait % (time ready but not on a cpu) and the voluntary context switches per second, and folds them by the phase of the second in
100 ms bins (the sample time modulo one second). The window is the measurement window of the run (t0..t1 of events.txt) or, with --window capture, the span of
the packet capture (capture/collect.txt), so that the bins line up with the capture phase tables. The 'owner' group is the half of the workers with the most
on-CPU time in the window, the 'other' group the rest.
With the run's probe log the same table is printed for the seconds whose probe PUBACK p99 is above --slow-ms and for the others. With --arrival-share (the
share of a second's messages that arrive in each 100 ms bin, from the capture) it prints the capacity curve: the CPU needed so far (messages arrived x the
average CPU per message, an ESTIMATE) against the CPU available so far (all workers, 100 ms per bin).
"""
import argparse
import collections
import importlib.util
import os
import re
import statistics
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location('probe_tails', os.path.join(HERE, 'probe-tails.py'))
pt = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pt)


def intervals(text, lo_ms, hi_ms, t_from=None, t_to=None):
    """[(t_ms, rank, cpu %, runq %, vol cs/s, interval ms)] per worker and sample interval whose length is between lo_ms and hi_ms."""
    last, out = {}, []
    for line in text.splitlines():
        if line.startswith('#') or not line.strip():
            continue
        t, rank, tid, cpu, runq, _, vol, _ = (int(x) for x in line.split('\t')[:8])
        prev = last.get(tid)
        last[tid] = (t, cpu, runq, vol)
        if prev is None or not lo_ms <= t - prev[0] <= hi_ms:
            continue
        if (t_from is not None and t < t_from) or (t_to is not None and t > t_to):
            continue
        dt = t - prev[0]
        out.append((t, rank, 100.0 * (cpu - prev[1]) / 1e6 / dt, 100.0 * (runq - prev[2]) / 1e6 / dt, 1000.0 * (vol - prev[3]) / dt, dt))
    return out


def owners(rows):
    total = collections.Counter()
    for _, rank, cpu, _, _, _ in rows:
        total[rank] += cpu
    ranked = sorted(total, key=total.get, reverse=True)
    return set(ranked[:len(ranked) // 2])


def by_phase(rows, owner_set, keep=lambda t: True):
    """{bin: dict of means} over the intervals whose time passes keep()."""
    bins = collections.defaultdict(list)
    for t, rank, cpu, runq, vol, _ in rows:
        if keep(t):
            bins[int((t % 1000) // 100)].append((rank in owner_set, cpu, runq, vol))
    table = {}
    for b, v in sorted(bins.items()):
        own = [x[1] for x in v if x[0]]
        oth = [x[1] for x in v if not x[0]]
        table[b] = {'n': len(v), 'all': statistics.mean(x[1] for x in v), 'owners': statistics.mean(own) if own else float('nan'),
                    'others': statistics.mean(oth) if oth else float('nan'), 'sat': 100.0 * sum(x[1] >= 95 for x in v) / len(v),
                    'runq': statistics.mean(x[2] for x in v), 'vol': statistics.mean(x[3] for x in v)}
    return table


def print_table(title, table, w):
    w(f'  {title}')
    w('    bin ms  samples  cpu% all  owners  others  workers>=95%  runq-wait%  vol cs/s')
    for b, r in table.items():
        w(f'    {b * 100:5d}  {r["n"]:7d}  {r["all"]:8.1f}  {r["owners"]:6.1f}  {r["others"]:6.1f}  {r["sat"]:11.1f}%  {r["runq"]:9.2f}  {r["vol"]:8.0f}')


def capacity(rows, shares, rate, w):
    """Cumulative CPU needed (ESTIMATE: messages x average CPU per message) against the CPU available per 100 ms bin."""
    workers = len({r[1] for r in rows})
    seconds = (max(r[0] for r in rows) - min(r[0] for r in rows)) / 1000.0
    cpu_ms = sum(r[2] / 100.0 * r[5] for r in rows)
    per_msg_us = cpu_ms * 1000.0 / (rate * seconds) if rate and seconds else float('nan')
    w(f'  capacity curve (ESTIMATE): {workers} workers, {rate:.0f} msg/s, average worker CPU per message {per_msg_us:.0f} us (all worker CPU over the window / messages)')
    w('    bin ms  arrived msgs  needed cpu-ms (cum)  available cpu-ms (cum)  needed/available')
    need = avail = 0.0
    for b, share in enumerate(shares):
        need += share * rate * per_msg_us / 1000.0
        avail += workers * 100.0
        w(f'    {b * 100:5d}  {share * rate:12.0f}  {need:19.0f}  {avail:21.0f}  {need / avail:15.2f}')


def window_ms(run_dir, which):
    run = pt.Run(run_dir)
    if which == 'capture':
        with open(os.path.join(run_dir, 'capture', 'collect.txt')) as f:
            m = re.search(r'start_ms (\d+) end_ms (\d+)', f.read())
        return run, int(m.group(1)), int(m.group(2))
    ev = run.events()
    return run, ev.get('t0'), ev.get('t1')


def report(run_dir, which, slow_ms, shares, out=sys.stdout):
    w = lambda s='': print(s, file=out)
    run, t_from, t_to = window_ms(run_dir, which)
    text = run.tar_member('recorder-broker.tgz', 'threads-100ms.tsv')
    if not text:
        w(f'== {run_dir}: no threads-100ms.tsv in recorder-broker.tgz')
        return
    rows = intervals(text, 70, 140, t_from, t_to)
    if not rows:
        w(f'== {run_dir}: no sample intervals in the window')
        return
    own = owners(rows)
    w(f'== {os.path.basename(run_dir.rstrip("/"))}: {len(rows)} worker intervals, window {which}, owners = {len(own)} of {len({r[1] for r in rows})} workers')
    print_table('all seconds', by_phase(rows, own), w)
    probe = run.file('probe-log.csv.gz') or run.file('probe-log.csv')
    t0 = run.events().get('t0')
    if probe and t0:
        prow = [r for r in pt.parse_probe_log(pt.read_text(probe))[1] if r['lat1'] is not None]
        p99 = {s: pt.pct(v, 0.99) for s, v in pt.per_second(prow, 'lat1', t0).items()}
        slow = lambda t: p99.get(int((t - t0) // 1000), 0) > slow_ms
        fast = lambda t: (int((t - t0) // 1000)) in p99 and not slow(t)
        print_table(f'seconds with probe PUBACK p99 above {slow_ms:g} ms', by_phase(rows, own, slow), w)
        print_table('other seconds', by_phase(rows, own, fast), w)
    if shares:
        summary = run.file('summary.json')
        rate = 0.0
        if summary:
            import json
            with open(summary) as f:
                rate = float(json.load(f).get('sent_msg_rate') or 0)
        capacity(rows, shares, rate, w)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('runs', nargs='+')
    p.add_argument('--window', choices=('run', 'capture'), default='run')
    p.add_argument('--slow-ms', type=float, default=50.0)
    p.add_argument('--arrival-share', help='ten comma separated shares of the second\'s messages per 100 ms bin')
    a = p.parse_args()
    shares = [float(x) for x in a.arrival_share.split(',')] if a.arrival_share else None
    for r in a.runs:
        report(r, a.window, a.slow_ms, shares)


if __name__ == '__main__':
    main()
