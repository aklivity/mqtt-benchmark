#!/usr/bin/env python3
"""Compare the arms of a run list (for example wakeup off versus on) from the run directories or results tgz files.

Usage: arm-compare.py <run dir|tgz>... [--threshold-ms 100] [--scenario NAME]
Groups the runs by scenario and by the `arm` of summary.json and prints, for the main probe window (events.txt t0..t1):
  per run   offered and Kafka rate, probe publishes and their p50/p99/max (PUBACK, or PUBREC for QoS 2), seconds holding a publish above the
            threshold, bursts versus smear (the slow seconds as runs of consecutive seconds, and the share of the slow publishes in the 10 worst
            seconds), JVM GC pauses and safepoints (count, total ms, max ms), host CPU busy mean and p99 per second, host context switches per
            second (vmstat), and the engine worker threads' CPU seconds and voluntary/involuntary context switches per second
  per arm   the same figures as min..max over its runs, and the order the runs were done in
  per worker the engine worker threads (by creation order) of each run
It then says what the number of runs per arm can and cannot support. It does not test significance and does not name causes: with 2 or 3 runs
per arm a difference is only reported when the ranges of the two arms do not overlap, and the earlier run-to-run spread of identical runs
(p99 of the PUBACK 77 to 420 ms between two builds, the QoS 2 PUBREC median 4.3 versus 21.7 ms between identical runs) is the yardstick.
A figure a run does not have (no per-publish log, no recorder, no gc log) is shown as '-'.
"""
import argparse
import collections
import datetime
import importlib.util
import json
import os
import statistics
import sys
import tarfile

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location('probe_tails', os.path.join(HERE, 'probe-tails.py'))
pt = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pt)

PRIOR_SPREAD = ('earlier identical runs differed by: PUBACK p99 77 to 420 ms (two builds), QoS 2 PUBREC median 4.3 versus 21.7 ms (same build, '
                'same config)')


def load_summary(run):
    p = run.file('summary.json')
    if not p:
        return {}
    with open(p) as f:
        return json.load(f)


def window(run):
    ev = run.events()
    return ev.get('t0'), ev.get('t1')


def probe_stats(run, t0, t1, threshold):
    p = run.file('probe-log.csv.gz') or run.file('probe-log.csv')
    if not p:
        return {}
    header, rows = pt.parse_probe_log(pt.read_text(p))
    rows = [r for r in rows if (t0 is None or r['wall_ms'] >= t0) and (t1 is None or r['wall_ms'] <= t1)]
    stage = 'lat1'
    values = [r[stage] for r in rows if r[stage] is not None]
    if not values:
        return {}
    origin = t0 if t0 is not None else min(r['wall_ms'] for r in rows)
    seconds = pt.per_second(rows, stage, origin)
    slow = pt.slow_seconds(seconds, threshold, 'max')
    count, holding, share = pt.smear_share(rows, stage, origin, threshold)
    runs = pt.bursts(slow)
    return {
        'qos': int(header.get('qos', 0)) if header.get('qos', '').isdigit() else None,
        'publishes': len(values),
        'timed_out': sum(1 for r in rows if r['flag'] not in ('ok', '')),
        'p50': pt.pct(values, 0.5), 'p99': pt.pct(values, 0.99), 'p999': pt.pct(values, 0.999), 'max': max(values),
        'seconds': len(seconds), 'slow_seconds': len(slow), 'bursts': len(runs),
        'longest_burst_s': max((d for _, d in runs), default=0),
        'slow_publishes': count, 'slow_in_10_worst_pct': 100.0 * share if count else None,
        'p99_of_second_p99': pt.pct([pt.pct(xs, 0.99) for xs in seconds.values()], 0.99),
    }


def gc_stats(run, t0, t1):
    p = run.file('gc.log.gz')
    if not p:
        return {}
    pauses, safepoints = [], []
    for line in pt.read_text(p).splitlines():
        r = pt.parse_gc_line(line)
        if r is None or (t0 is not None and r[0] < t0) or (t1 is not None and r[0] > t1):
            continue
        (safepoints if 'Safepoint' in line else pauses).append(r[1])
    return {'gc_pauses': len(pauses), 'gc_pause_total_ms': sum(pauses), 'gc_pause_max_ms': max(pauses, default=0.0),
            'safepoints': len(safepoints), 'safepoint_total_ms': sum(safepoints), 'safepoint_max_ms': max(safepoints, default=0.0)}


def cpu_busy_series(text, t0, t1):
    """Per-second host busy percent (not idle, not iowait) from the 'cpu' lines of cpustat.tsv."""
    prev, out = None, []
    for line in text.splitlines():
        p = line.split('\t')
        if len(p) < 9 or p[1] != 'cpu':
            continue
        t = int(p[0])
        v = [int(x) for x in p[2:10]]
        total, idle = sum(v), v[3] + v[4]
        if prev and (t0 is None or t >= t0) and (t1 is None or t <= t1) and total > prev[1]:
            out.append(100.0 * (1 - (idle - prev[2]) / (total - prev[1])))
        prev = (t, total, idle)
    return out


def vmstat_cs(text, t0, t1):
    """Context switches per second of every `vmstat -t 1` line inside the window (the first line is an average since boot and is skipped)."""
    out = []
    lines = [l for l in text.splitlines() if l.strip() and not l.lstrip().startswith(('procs', 'r '))]
    for line in lines[1:]:
        p = line.split()
        try:
            cs = int(p[11])
            when = datetime.datetime.strptime(p[-2] + ' ' + p[-1], '%Y-%m-%d %H:%M:%S').replace(tzinfo=datetime.timezone.utc).timestamp() * 1000
        except (ValueError, IndexError):
            continue
        if (t0 is None or when >= t0) and (t1 is None or when <= t1):
            out.append(cs)
    return out


def worker_deltas(text, t0, t1, tick_hz=100):
    """{worker label: (cpu seconds, voluntary cs/s, involuntary cs/s)} from the first to the last sample of each engine worker thread in the window.

    The kernel thread name holds 15 characters, so on a host with 10 or more workers 'engine/worker#10' to '#19' all read 'engine/worker#1' (and 20-29, 30-31
    likewise): the threads are told apart by their thread id, and numbered in creation order (the engine creates worker 0, 1, 2 ... in order, so the lowest
    thread id is worker 0).
    """
    first, last, name = {}, {}, {}
    for line in text.splitlines():
        p = line.split('\t')
        if len(p) < 12 or not p[3].startswith('engine/worker'):
            continue
        t = int(p[0])
        if (t0 is not None and t < t0) or (t1 is not None and t > t1):
            continue
        tid = int(p[1])
        sample = (t, int(p[5]) + int(p[6]), int(p[10]), int(p[11]))
        first.setdefault(tid, sample)
        last[tid] = sample
        name[tid] = p[3]
    out = {}
    for rank, tid in enumerate(sorted(first)):
        a, b = first[tid], last[tid]
        dt = max(1e-9, (b[0] - a[0]) / 1000.0)
        out[f'engine/worker#{rank}'] = ((b[1] - a[1]) / tick_hz, (b[2] - a[2]) / dt, (b[3] - a[3]) / dt)
    return out


def host_stats(run, t0, t1):
    out = {}
    cpu = run.tar_member('recorder-broker.tgz', 'cpustat.tsv')
    if cpu:
        busy = cpu_busy_series(cpu, t0, t1)
        if busy:
            out['cpu_mean'], out['cpu_p99'] = statistics.mean(busy), pt.pct(busy, 0.99)
    vm = run.tar_member('recorder-broker.tgz', 'vmstat.txt')
    if vm:
        cs = vmstat_cs(vm, t0, t1)
        if cs:
            out['host_cs_mean'], out['host_cs_p99'] = statistics.mean(cs), pt.pct(cs, 0.99)
    th = run.tar_member('recorder-broker.tgz', 'threads.tsv')
    workers = worker_deltas(th, t0, t1) if th else {}
    if workers:
        cpu_s = [w[0] for w in workers.values()]
        out['worker_cpu_total_s'], out['worker_cpu_max_s'] = sum(cpu_s), max(cpu_s)
        out['worker_vol_cs_total'] = sum(w[1] for w in workers.values())
        out['worker_invol_cs_total'] = sum(w[2] for w in workers.values())
    return out, workers


def collect(path, threshold):
    run = pt.Run(path)
    summary = load_summary(run)
    t0, t1 = window(run)
    host, workers = host_stats(run, t0, t1)
    rec = {'path': path, 'run_id': summary.get('run_id', os.path.basename(path.rstrip('/'))), 'scenario': summary.get('scenario', '?'),
           'arm': summary.get('arm') or '(none)', 'sent': summary.get('sent_msg_rate'), 'kafka': summary.get('kafka_msg_rate'),
           'delivery': summary.get('delivery_pct'), 'worker_wakeup': summary.get('worker_wakeup'), 'workers': workers}
    rec.update(probe_stats(run, t0, t1, threshold))
    rec.update(gc_stats(run, t0, t1))
    rec.update(host)
    return rec


def fmt(v, digits=1):
    return '-' if v is None else (f'{v:.{digits}f}' if isinstance(v, float) else str(v))


METRICS = [
    ('kafka', 'kafka msg/s', 0), ('publishes', 'probe publishes', 0), ('p50', 'p50 ms', 2), ('p99', 'p99 ms', 1), ('p999', 'p99.9 ms', 1),
    ('max', 'max ms', 1), ('slow_seconds', 'seconds > threshold', 0), ('bursts', 'bursts', 0), ('longest_burst_s', 'longest burst s', 0),
    ('slow_in_10_worst_pct', 'slow in 10 worst s %', 0), ('gc_pauses', 'gc pauses', 0), ('gc_pause_total_ms', 'gc pause total ms', 0),
    ('gc_pause_max_ms', 'gc pause max ms', 1), ('safepoint_total_ms', 'safepoint total ms', 0), ('cpu_mean', 'host cpu mean %', 1),
    ('cpu_p99', 'host cpu p99 %', 1), ('host_cs_mean', 'host cs/s mean', 0), ('worker_cpu_total_s', 'workers cpu s', 1),
    ('worker_cpu_max_s', 'busiest worker cpu s', 1), ('worker_vol_cs_total', 'workers vol cs/s', 0),
    ('worker_invol_cs_total', 'workers invol cs/s', 0),
]


def range_of(values, digits):
    values = [v for v in values if v is not None]
    if not values:
        return '-'
    lo, hi = min(values), max(values)
    return fmt(lo, digits) if lo == hi else f'{fmt(lo, digits)}..{fmt(hi, digits)}'


def overlap(a, b):
    a = [v for v in a if v is not None]
    b = [v for v in b if v is not None]
    return None if not a or not b else not (max(a) < min(b) or max(b) < min(a))


def report(recs, threshold, out=sys.stdout):
    w = lambda s='': print(s, file=out)
    by_scenario = collections.defaultdict(lambda: collections.defaultdict(list))
    for r in recs:
        by_scenario[r['scenario']][r['arm']].append(r)
    for scenario, arms in by_scenario.items():
        w(f'=== {scenario}: arms {", ".join(f"{a} ({len(rs)} runs)" for a, rs in arms.items())}')
        w(f'  threshold {threshold:g} ms; the order of the runs in each arm is the order of the run ids (the timestamp in them)')
        for arm, rs in arms.items():
            rs.sort(key=lambda r: r['run_id'].rsplit('-', 1)[-1])
            w(f'  -- {arm}: per run (wakeup {rs[0]["worker_wakeup"]})')
            w('     ' + 'run'.ljust(10) + ''.join(label[:14].rjust(15) for _, label, _ in METRICS[:12]))
            for i, r in enumerate(rs, 1):
                w('     ' + f'#{i} {r["run_id"].rsplit("-", 1)[-1][-7:-1]}'.ljust(10) + ''.join(fmt(r.get(k), d).rjust(15) for k, _, d in METRICS[:12]))
            w('     ' + 'run'.ljust(10) + ''.join(label[:14].rjust(15) for _, label, _ in METRICS[12:]))
            for i, r in enumerate(rs, 1):
                w('     ' + f'#{i} {r["run_id"].rsplit("-", 1)[-1][-7:-1]}'.ljust(10) + ''.join(fmt(r.get(k), d).rjust(15) for k, _, d in METRICS[12:]))
        w('  -- per arm, min..max over its runs')
        names = list(arms)
        w('     ' + 'figure'.ljust(26) + ''.join(a[:28].rjust(30) for a in names) + ('   ranges overlap?' if len(names) == 2 else ''))
        for key, label, digits in METRICS:
            cells = [range_of([r.get(key) for r in arms[a]], digits) for a in names]
            tail = ''
            if len(names) == 2:
                o = overlap([r.get(key) for r in arms[names[0]]], [r.get(key) for r in arms[names[1]]])
                tail = '   ' + ('-' if o is None else ('yes' if o else 'NO'))
            w('     ' + label.ljust(26) + ''.join(c.rjust(30) for c in cells) + tail)
        w('  -- per engine worker thread (cpu s, voluntary cs/s, involuntary cs/s), one line per run')
        for arm, rs in arms.items():
            for i, r in enumerate(rs, 1):
                if r['workers']:
                    busy = sorted(r['workers'].items(), key=lambda kv: -kv[1][0])[:5]
                    cells = '  '.join(f'{n.split("#")[-1]}:{c:.0f}/{v:.0f}/{iv:.0f}' for n, (c, v, iv) in busy)
                    w(f'     {arm} #{i}: {len(r["workers"])} workers, busiest 5 {cells}')
                else:
                    w(f'     {arm} #{i}: no per-thread recording')
        w()
    counts = sorted({len(rs) for arms in by_scenario.values() for rs in arms.values()})
    w('What this number of runs can and cannot support')
    w(f'  runs per arm: {", ".join(map(str, counts))}. {PRIOR_SPREAD}.')
    w('  - No significance is claimed and none is computed: with this few runs a mean or a p-value would hide the spread; the ranges are shown instead.')
    w('  - A figure supports a difference between arms only when the ranges do not overlap ("NO" above) AND the gap is larger than the earlier')
    w('    run-to-run spread of the same figure; an overlapping range, or a gap inside that spread, supports no claim in either direction.')
    w('  - Order effects (a warm host, a drifting Kafka log) are not separable from the arm with 2 or 3 runs: the ABBA / ABBAAB orders only make a')
    w('    one-directional drift visible as a difference between the first and last run of one arm; check that before reading an arm difference.')
    w('  - Tail figures (p99.9, max, longest burst) rest on a handful of events per run; read them as examples, not rates.')
    w('  - The per-thread figures show where CPU and switches went; they do not by themselves say why latency moved.')


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('paths', nargs='+')
    ap.add_argument('--threshold-ms', type=float, default=100.0)
    ap.add_argument('--scenario')
    a = ap.parse_args()
    paths = []
    for p in a.paths:
        if os.path.isdir(p) and not os.path.exists(os.path.join(p, 'summary.json')):
            paths += sorted(os.path.join(p, d) for d in os.listdir(p) if os.path.isdir(os.path.join(p, d)) or d.endswith(('.tgz', '.tar.gz')))
        else:
            paths.append(p)
    missing = [p for p in paths if not os.path.exists(p)]
    if missing:
        sys.exit('not found: ' + ', '.join(missing))
    recs = [r for r in (collect(p, a.threshold_ms) for p in paths) if not a.scenario or r['scenario'] == a.scenario]
    if not recs:
        sys.exit('no runs found')
    report(recs, a.threshold_ms)


if __name__ == '__main__':
    main()
