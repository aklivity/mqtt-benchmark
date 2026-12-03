#!/usr/bin/env python3
"""How evenly the network work and the busy time spread over the CPUs of the Zilla host in a run's window.

Usage: net-spread.py <run dir>...
From recorder-broker.tgz (cpustat.tsv: per-CPU user/system/irq/softirq time every second; softirqs.tsv when the run has it: NET_RX/NET_TX counts per CPU) and
events.txt (t0, t1) it prints, per run: the CPUs whose softirq time is above 5% of their time and how much, the spread (min/median/max) of softirq % and of
busy %, and (with softirqs.tsv) the share of NET_RX handled by the busiest 8 CPUs.
"""
import os
import statistics
import sys
import tarfile


def member(path, suffix):
    with tarfile.open(path) as t:
        for m in t.getmembers():
            if m.name.endswith(suffix):
                return t.extractfile(m).read().decode(errors='replace')
    return None


def window(path):
    ev = {}
    with open(path) as f:
        for line in f:
            p = line.split()
            if len(p) == 2:
                ev[p[1]] = int(p[0])
    return ev['t0'], ev['t1']


def cpu_shares(text, t0, t1):
    """{cpu: (busy %, softirq %, hard irq %)} over the window from cumulative /proc/stat ticks."""
    first, last = {}, {}
    for line in text.splitlines():
        p = line.split('\t')
        if len(p) < 10 or p[1] == 'cpu' or not (t0 <= int(p[0]) <= t1):
            continue
        v = [int(x) for x in p[2:10]]
        first.setdefault(p[1], v)
        last[p[1]] = v
    out = {}
    for cpu in first:
        d = [b - a for a, b in zip(first[cpu], last[cpu])]
        total = sum(d) or 1
        out[int(cpu[3:])] = (100.0 * (total - d[3] - d[4]) / total, 100.0 * d[6] / total, 100.0 * d[5] / total)
    return out


def net_rx_share(text, t0, t1, top=8):
    """Share of the window's NET_RX softirqs on the `top` busiest CPUs (None without the recording)."""
    first = last = None
    for line in text.splitlines():
        p = line.split('\t')
        if len(p) < 4 or p[1] != 'NET_RX:' or not (t0 <= int(p[0]) <= t1):
            continue
        v = [int(x) for x in p[2:]]
        first = first or v
        last = v
    if first is None:
        return None
    d = sorted((b - a for a, b in zip(first, last)), reverse=True)
    return 100.0 * sum(d[:top]) / (sum(d) or 1)


def report(run, out=sys.stdout):
    t0, t1 = window(os.path.join(run, 'events.txt'))
    tgz = os.path.join(run, 'recorder-broker.tgz')
    shares = cpu_shares(member(tgz, 'cpustat.tsv'), t0, t1)
    soft = [s for _, s, _ in shares.values()]
    busy = [b for b, _, _ in shares.values()]
    hot = sorted(c for c, (_, s, _) in shares.items() if s > 5)
    print(f'== {os.path.basename(run.rstrip("/"))} window {(t1 - t0) / 1000:.0f} s', file=out)
    print(f'  cpus with softirq > 5%: {len(hot)} {hot}; softirq % min/median/max {min(soft):.1f}/{statistics.median(soft):.1f}/{max(soft):.1f}; '
          f'busy % min/median/max {min(busy):.0f}/{statistics.median(busy):.0f}/{max(busy):.0f}; stdev of busy % {statistics.pstdev(busy):.1f}', file=out)
    text = member(tgz, 'softirqs.tsv')
    share = net_rx_share(text, t0, t1) if text else None
    print('  NET_RX share on the 8 busiest cpus: ' + (f'{share:.0f}%' if share is not None else 'not recorded in this run (no softirqs.tsv)'), file=out)


if __name__ == '__main__':
    for r in sys.argv[1:]:
        report(r)
