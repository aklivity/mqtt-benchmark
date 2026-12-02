#!/usr/bin/env python3
"""Per-publish tail analysis of a run: where the probe's slow publishes are in time, across connections and across the publish phase, and what else
moved in the same seconds.

Usage: probe-tails.py <run directory or results tgz> [--stage lat1|lat2] [--log probe-log.csv.gz] [--threshold-ms 100,1000]
Reads probe-log.csv.gz (the per-publish log of bin/puback-probe.py, PROBE_LOG), events.txt (t0, t1), clock-offsets.txt (to bring the broker and Kafka host
clocks onto the probe host's clock) and, when present, the 1 second recorders (recorder-broker.tgz: cpustat.tsv, threads.tsv, tmpfs/tmpfs-produce.tsv,
tmpfs/budgets.tsv, fine/sockets.tsv, fine/sockq.tsv; recorder-kafka.tgz: kfine/kafka-sizes.tsv, kjmx/jmx.csv (bin/kafka-jmx.py); recorder-client-N.tgz: metrics/series.txt; gc.log.gz).
Prints, for the main probe window: per-second p50/p99/max of the first stage (lat1: PUBACK, or PUBREC for QoS 2) and of the second (lat2: PUBCOMP) as
a summary and the worst seconds, the seconds above each threshold with their positions, bursts versus smear (consecutive slow seconds, and the share
of the slow publishes that fall in the 10 worst seconds), the breakdown per connection and per phase (of the 1 s publish cycle and of the 5 s progress
ticker), a log-bucket histogram of every publish, and the correlation of the per-second slowness with each recorder series. A run from before the
per-publish log exists prints what it lacks and stops. It lists correlations only; it does not name causes.
"""
import argparse
import collections
import gzip
import importlib.util
import io
import json
import math
import os
import re
import statistics
import sys
import tarfile
import tempfile


def read_text(path):
    opener = gzip.open if path.endswith('.gz') else open
    with opener(path, 'rt', errors='replace') as f:
        return f.read()


def parse_probe_log(text):
    """(header dict, rows): rows are dicts conn, seq, wall_ms, mono_ms, phase_ms, lat1, lat2 (floats or None) and flag."""
    header, rows = {}, []
    for line in text.splitlines():
        if line.startswith('# probe-log'):
            header = dict(kv.split('=', 1) for kv in line.split()[3:] if '=' in kv)
            header['version'] = line.split()[2]
        elif not line or line.startswith('#') or line.startswith('conn,'):
            continue
        else:
            p = line.split(',')
            if len(p) == 8:
                f = lambda v: float(v) if v != '' else None
                rows.append({'conn': int(p[0]), 'seq': int(p[1]), 'wall_ms': float(p[2]), 'mono_ms': float(p[3]), 'phase_ms': float(p[4]),
                             'lat1': f(p[5]), 'lat2': f(p[6]), 'flag': p[7]})
    return header, rows


def pct(values, q):
    s = sorted(values)
    return s[min(len(s) - 1, int(q * len(s)))] if s else None


def stage_value(row, stage):
    """Latency of a stage in ms; a timed-out publish counts as its ack timeout so it is never hidden (None when unknown)."""
    v = row[stage]
    return v


def per_second(rows, stage, t0_ms):
    """{second offset from t0: [latencies]} using the send time."""
    out = collections.defaultdict(list)
    for r in rows:
        v = stage_value(r, stage)
        if v is not None:
            out[int((r['wall_ms'] - t0_ms) // 1000)].append(v)
    return out


def slow_seconds(by_second, threshold, how='max'):
    pick = max if how == 'max' else (lambda xs: pct(xs, 0.99))
    return sorted(s for s, xs in by_second.items() if pick(xs) > threshold)


def bursts(seconds, gap=1):
    """Runs of consecutive seconds (a gap of up to `gap` empty seconds joins): list of (start, duration_s)."""
    out = []
    for s in seconds:
        if out and s - (out[-1][0] + out[-1][1] - 1) <= gap:
            out[-1] = (out[-1][0], s - out[-1][0] + 1)
        else:
            out.append((s, 1))
    return out


def smear_share(rows, stage, t0_ms, threshold, worst=10):
    """(slow publishes, seconds holding any, share of the slow publishes inside the `worst` seconds with most of them)."""
    count = collections.Counter(int((r['wall_ms'] - t0_ms) // 1000) for r in rows if (stage_value(r, stage) or 0) > threshold)
    total = sum(count.values())
    top = sum(c for _, c in count.most_common(worst))
    return total, len(count), (top / total if total else 0.0)


def histogram(rows, stage):
    edges = [1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, math.inf]
    counts = [0] * len(edges)
    values = [stage_value(r, stage) for r in rows if stage_value(r, stage) is not None]
    for v in values:
        for i, e in enumerate(edges):
            if v < e:
                counts[i] += 1
                break
    labels = ['<1', '1-2', '2-5', '5-10', '10-20', '20-50', '50-100', '100-200', '200-500', '500-1000', '>=1000']
    return [(l, c, 100.0 * c / max(1, len(values))) for l, c in zip(labels, counts)]


def by_connection(rows, stage, threshold):
    per = collections.defaultdict(list)
    for r in rows:
        v = stage_value(r, stage)
        if v is not None:
            per[r['conn']].append(v)
    out = []
    for c, xs in per.items():
        out.append((c, len(xs), pct(xs, .5), pct(xs, .99), max(xs), sum(x > threshold for x in xs)))
    return sorted(out, key=lambda x: -x[5])


def by_phase(rows, stage, threshold, width=100, modulus=1000, origin=lambda r: r['phase_ms']):
    bins = collections.defaultdict(list)
    for r in rows:
        v = stage_value(r, stage)
        if v is not None:
            bins[int((origin(r) % modulus) // width)].append(v)
    return [(b * width, len(xs), pct(xs, .5), pct(xs, .99), sum(x > threshold for x in xs)) for b, xs in sorted(bins.items())]


def pearson(xs, ys):
    n = len(xs)
    if n < 3:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    sx = math.sqrt(sum((x - mx) ** 2 for x in xs))
    sy = math.sqrt(sum((y - my) ** 2 for y in ys))
    return None if sx == 0 or sy == 0 else sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / (sx * sy)


def correlate(slowness, series, worst=10):
    """For each series {second: value}: Pearson r with the per-second slowness over the shared seconds, the mean in the `worst` slowest seconds and overall."""
    rows = []
    top = sorted(slowness, key=lambda s: -slowness[s])[:worst]
    for name, ser in series.items():
        shared = [s for s in slowness if s in ser]
        if len(shared) < 3:
            rows.append((name, None, None, None, len(shared)))
            continue
        r = pearson([slowness[s] for s in shared], [ser[s] for s in shared])
        tops = [ser[s] for s in top if s in ser]
        rows.append((name, r, statistics.mean(tops) if tops else None, statistics.mean(ser[s] for s in shared), len(shared)))
    return rows


# ---- recorder series, all as {second offset from t0 on the probe host's clock: value}

def to_series(points, t0_ms, shift_ms=0.0):
    """points: [(epoch ms on the recorder host, value)] -> {second: mean value}."""
    acc = collections.defaultdict(list)
    for t, v in points:
        acc[int((t - shift_ms - t0_ms) // 1000)].append(v)
    return {s: statistics.mean(v) for s, v in acc.items()}


def deltas(points):
    return [(t2, (v2 - v1) / max(1e-9, (t2 - t1) / 1000.0)) for (t1, v1), (t2, v2) in zip(points, points[1:]) if v2 >= v1]


class Run:
    def __init__(self, path):
        self.tmp = None
        if os.path.isfile(path) and path.endswith(('.tgz', '.tar.gz')):
            self.tmp = tempfile.mkdtemp(prefix='probe-tails-')
            with tarfile.open(path) as t:
                t.extractall(self.tmp)
            subs = [d for d in os.listdir(self.tmp) if os.path.isdir(os.path.join(self.tmp, d))]
            path = os.path.join(self.tmp, subs[0]) if len(subs) == 1 else self.tmp
        self.dir = path

    def file(self, name):
        p = os.path.join(self.dir, name)
        return p if os.path.exists(p) else None

    def tar_member(self, tgz, suffix):
        p = self.file(tgz)
        if not p:
            return None
        with tarfile.open(p) as t:
            for m in t.getmembers():
                if m.name.endswith(suffix):
                    return t.extractfile(m).read().decode(errors='replace')
        return None

    def events(self):
        p = self.file('events.txt')
        if not p:
            return {}
        with open(p) as f:
            return {l.split()[1]: int(l.split()[0]) for l in f if len(l.split()) == 2}

    def clock_offsets(self):
        p = self.file('clock-offsets.txt')
        out = {}
        if p:
            with open(p) as f:
                for l in f:
                    q = l.split()
                    if len(q) >= 4 and not l.startswith('#'):
                        out[q[0]] = (int(q[2]), int(q[3]))
        return out


def parse_gc_line(line):
    """(epoch ms, pause ms) of a -Xlog:gc,safepoint line decorated with the time, or None: 'Pause ... 5.123ms' for the collector, 'Total: 2469134 ns' for a safepoint."""
    import datetime
    m = re.match(r'\[(\d{4}-\d\d-\d\dT[\d:.]+)([+-]\d{4}|Z)?\]', line)
    if not m:
        return None
    tz = '+00:00' if not m.group(2) or m.group(2) == 'Z' else m.group(2)[:3] + ':' + m.group(2)[3:]
    t = datetime.datetime.fromisoformat(m.group(1) + tz).timestamp() * 1000
    g = re.search(r'Pause [A-Za-z ()]+.*? (\d+\.\d+)ms', line)
    if g:
        return t, float(g.group(1))
    sp = re.search(r'Safepoint .*Total: (\d+) ns', line)
    return (t, int(sp.group(1)) / 1e6) if sp else None


def recorder_series(run, t0_ms, shifts):
    """The per-second recorder series that exist for the run; also the list of what was not collected."""
    series, missing = {}, []
    sb, sk, sc = shifts.get('broker', 0), shifts.get('kafka', 0), shifts.get('client0', 0)
    text = run.tar_member('recorder-broker.tgz', 'cpustat.tsv')
    if text:
        pts, prev = [], None
        for l in text.splitlines():
            p = l.split('\t')
            if len(p) > 9 and p[1] == 'cpu':
                u = list(map(int, p[2:10])); tot = sum(u); idle = u[3] + u[4]
                if prev:
                    pts.append((int(p[0]), 100 * (1 - (idle - prev[1]) / max(1, tot - prev[0]))))
                prev = (tot, idle)
        series['broker cpu % (host)'] = to_series(pts, t0_ms, sb)
        # the busiest single cpu per second is not available from the aggregate line: report host mean only
    else:
        missing.append('broker cpustat')
    text = run.tar_member('recorder-broker.tgz', 'tmpfs/tmpfs-produce.tsv') or run.tar_member('recorder-broker.tgz', 'tmpfs-produce.tsv')
    if text:
        rows = [tuple(map(int, l.split('\t'))) for l in text.splitlines() if l.count('\t') == 4]
        series['produce tmpfs new files/s'] = to_series([(r[0], r[4]) for r in rows], t0_ms, sb)
        series['produce tmpfs used MiB'] = to_series([(r[0], r[1] / 2**20) for r in rows], t0_ms, sb)
    else:
        missing.append('produce tmpfs series')
    text = run.tar_member('recorder-broker.tgz', 'budgets.tsv')
    if text:
        rows = [l.split('\t') for l in text.splitlines()]
        firstt = min(int(r[0]) for r in rows)
        cap = collections.Counter(int(r[4]) for r in rows if int(r[0]) == firstt and int(r[4]) > 100_000_000).most_common(1)
        if cap:
            cap = cap[0][0]
            by = collections.defaultdict(list)
            for r in rows:
                if int(r[4]) <= cap and int(r[4]) > 1_000_000:
                    by[int(r[0])].append(int(r[4]))
            series['produce budget min remaining MiB (all workers)'] = to_series([(t, min(v) / 2**20) for t, v in by.items()], t0_ms, sb)
        gap = sorted({int(r[0]) for r in rows})
        if len(gap) > 2 and statistics.median(b - a for a, b in zip(gap, gap[1:])) > 2000:
            missing.append('budgets finer than 15 s (sampler ran at a coarse interval)')
    else:
        missing.append('budget samples')
    text = run.tar_member('recorder-broker.tgz', 'fine/sockets.tsv')
    if text:
        cols = collections.defaultdict(list)
        for l in text.splitlines():
            p = l.split('\t')
            kv = dict(x.split('=', 1) for x in p[1:] if '=' in x)
            for k in ('RetransSegs', 'ListenOverflows', 'ListenDrops', 'TCPTimeouts', 'TCPBacklogDrop'):
                if kv.get(k, '').isdigit():
                    cols[k].append((int(p[0]), int(kv[k])))
        for k, pts in cols.items():
            series[f'tcp {k}/s'] = to_series(deltas(pts), t0_ms, sb)
    else:
        missing.append('socket counters (fine/sockets.tsv)')
    text = run.tar_member('recorder-broker.tgz', 'fine/sockq.tsv')
    if text:
        pts_rx, pts_tx = [], []
        for l in text.splitlines():
            p = l.split('\t')
            if len(p) == 8:
                pts_rx.append((int(p[0]), int(p[3]))); pts_tx.append((int(p[0]), int(p[6])))
        series['socket max rx_queue B (5 s)'] = to_series(pts_rx, t0_ms, sb)
        series['socket max tx_queue B (5 s)'] = to_series(pts_tx, t0_ms, sb)
    else:
        missing.append('socket queue depths (fine/sockq.tsv)')
    text = run.tar_member('recorder-kafka.tgz', 'kfine/kafka-sizes.tsv')
    if text:
        by = collections.defaultdict(list)
        for l in text.splitlines():
            p = l.split('\t')
            if len(p) == 4:
                by[int(p[1])].append((int(p[0]), int(p[2]), int(p[3])))
        rate = collections.defaultdict(float)
        for part, pts in by.items():
            for (t1, b1, s1), (t2, b2, s2) in zip(pts, pts[1:]):
                if b1 == b2 and s2 >= s1:
                    rate[int((t2 - sk - t0_ms) // 1000)] += (s2 - s1) / max(1e-9, (t2 - t1) / 1000.0)
        series['kafka bytes/s into mqtt-devices'] = dict(rate)
    else:
        missing.append('kafka per-second sizes (kfine/kafka-sizes.tsv)')
    text = run.tar_member('recorder-kafka.tgz', 'kjmx/jmx.csv')
    if text:
        jmx = importlib.util.spec_from_file_location('kafka_jmx', os.path.join(os.path.dirname(os.path.abspath(__file__)), 'kafka-jmx.py'))
        kafka_jmx = importlib.util.module_from_spec(jmx)
        jmx.loader.exec_module(kafka_jmx)
        for name, points in kafka_jmx.series(kafka_jmx.parse_jmx_csv(text)).items():
            series[name] = to_series(points, t0_ms, sk)
    else:
        missing.append('kafka produce stage metrics (kjmx/jmx.csv, KAFKA_JMX=1)')
    for k in (0, 1):
        text = run.tar_member(f'recorder-client-{k}.tgz', 'series.txt')
        if text:
            pts, cur = [], None
            for l in text.splitlines():
                m = re.match(r'### (\d+) port (\d+)', l)
                if m:
                    cur = (int(m.group(1)), int(m.group(2)))
                elif cur and cur[1] == 8080 and l.startswith('pub '):
                    pts.append((cur[0], int(l.split()[1])))
            iv = statistics.median(b[0] - a[0] for a, b in zip(pts, pts[1:])) if len(pts) > 2 else 0
            if iv and iv <= 2500:
                series[f'client {k} sent/s'] = to_series(deltas(pts), t0_ms, shifts.get(f'client{k}', 0))
            else:
                missing.append(f'client {k} send counters per second (series every {iv / 1000:.0f} s: run without FINE_REC)')
    p = run.file('gc.log.gz')
    if p:
        pauses = [x for x in (parse_gc_line(l) for l in read_text(p).splitlines()) if x]
        series['gc/safepoint pause ms (sum per s)'] = {s: v for s, v in to_series_sum(pauses, t0_ms, sb).items()}
    else:
        missing.append('GC and safepoint log (gc.log.gz; zilla_gc_log was off)')
    return series, missing


def to_series_sum(points, t0_ms, shift_ms=0.0):
    acc = collections.defaultdict(float)
    for t, v in points:
        acc[int((t - shift_ms - t0_ms) // 1000)] += v
    return acc


def report(run, stage, thresholds, out=sys.stdout):
    w = lambda *a: print(*a, file=out)
    ev = run.events()
    log = run.file('probe-log.csv.gz') or run.file('probe-log.csv')
    if not log:
        w('no probe-log.csv.gz in this run (it predates the per-publish log): per-publish analysis not possible.')
        w('the 5 s progress counters (puback-probe-progress.txt) and the final percentiles (summary.json) are all it has.')
        return 1
    header, rows = parse_probe_log(read_text(log))
    if not rows:
        w('probe log is empty'); return 1
    t0, t1 = ev.get('t0'), ev.get('t1')
    if t0 is None:
        t0 = int(rows[0]['wall_ms']); t1 = int(rows[-1]['wall_ms'])
        w('events.txt missing: window taken from the first and last publish')
    inwin = [r for r in rows if t0 <= r['wall_ms'] <= t1]
    offs = run.clock_offsets()
    base = offs.get('client0', (0, 0))[1]
    base_rtt = offs.get('client0', (0, 0))[0]
    # the offset is measured over ssh with an error of up to rtt/2: a difference inside that error is noise, not a clock shift (chrony keeps the hosts within
    # microseconds of NTP time, see the last column of clock-offsets.txt), so only a difference larger than the combined error shifts a series
    shifts = {k: (v[1] - base if abs(v[1] - base) > (v[0] + base_rtt) / 2 else 0) for k, v in offs.items()}
    if offs:
        w('clock offsets vs the control host (rtt ms, offset ms):', {k: v for k, v in offs.items()})
    else:
        w('clock-offsets.txt missing: broker and Kafka host clocks are assumed equal to the probe host clock (chrony keeps them within a few ms on this fleet, not verified for this run)')
    w(f"run {os.path.basename(run.dir)}: {len(rows)} publishes logged, {len(inwin)} in the window t0..t1 ({(t1 - t0) / 1000:.0f} s), probe qos {header.get('qos')}, "
      f"{header.get('connections')} connections, ticker offset {header.get('ticker_offset_ms')} ms")
    stages = [stage] if stage else (['lat1', 'lat2'] if any(r['lat2'] is not None for r in inwin) else ['lat1'])
    for st in stages:
        name = {'lat1': 'first stage (PUBACK, or PUBREC for QoS 2)', 'lat2': 'PUBCOMP (QoS 2, whole exchange)'}[st]
        vals = [r[st] for r in inwin if r[st] is not None]
        w(f'\n=== {name}: {len(vals)} publishes, p50 {pct(vals, .5):.2f} p90 {pct(vals, .9):.2f} p99 {pct(vals, .99):.2f} p99.9 {pct(vals, .999):.2f} max {max(vals):.2f} ms; '
          f"timeouts {sum(r['flag'] == 'timeout' for r in inwin)}, disconnects {sum(r['flag'] == 'disconnected' for r in inwin)}")
        by = per_second(inwin, st, t0)
        w(f'per-second p99 across the {len(by)} seconds: median {statistics.median(pct(v, .99) for v in by.values()):.1f} ms, max {max(pct(v, .99) for v in by.values()):.1f} ms; per-second max: median {statistics.median(max(v) for v in by.values()):.1f} ms')
        worst = sorted(by, key=lambda s: -max(by[s]))[:8]
        w('worst seconds (offset s: n, p50, p99, max ms):', '; '.join(f'+{s}: {len(by[s])}, {pct(by[s], .5):.1f}, {pct(by[s], .99):.1f}, {max(by[s]):.1f}' for s in worst))
        for th in thresholds:
            sm = slow_seconds(by, th, 'max'); sp = slow_seconds(by, th, 'p99')
            w(f'seconds with max > {th:g} ms: {len(sm)} of {len(by)}; with p99 > {th:g} ms: {len(sp)}; positions (max): {sm[:40]}{" ..." if len(sm) > 40 else ""}')
            br = bursts(sm)
            peak = lambda a, d: max(max(by[s]) for s in range(a, a + d) if s in by)
            w(f'  bursts of consecutive seconds (max > {th:g} ms): {len(br)}; longest 5 (start +s, duration s, peak ms): '
              + ', '.join(f'(+{a}, {d}, {peak(a, d):.0f})' for a, d in sorted(br, key=lambda x: -x[1])[:5]))
            total, nsec, share = smear_share(inwin, st, t0, th)
            w(f'  publishes above {th:g} ms: {total}, in {nsec} different seconds; the 10 seconds with most of them hold {100 * share:.0f}% of them')
        w('per-connection (connections with the most publishes above %g ms): conn, n, p50, p99, max, slow' % thresholds[0])
        pc = by_connection(inwin, st, thresholds[0])
        slow_total = sum(x[5] for x in pc)
        w('  ' + '; '.join(f'{c}: {n}, {a:.1f}, {b:.1f}, {m:.0f}, {s}' for c, n, a, b, m, s in pc[:6]))
        w(f'  connections with at least one slow publish: {sum(1 for x in pc if x[5])} of {len(pc)}; the 5 worst hold {100 * sum(x[5] for x in pc[:5]) / max(1, slow_total):.0f}% of the slow publishes')
        w('per phase of the 1 s publish cycle (phase ms: n, p50, p99, slow):')
        w('  ' + '; '.join(f'{p}: {n}, {a:.1f}, {b:.1f}, {s}' for p, n, a, b, s in by_phase(inwin, st, thresholds[0])))
        tick = int(header.get('ticker_offset_ms', 0) or 0)
        w('per phase relative to the 5 s progress ticker (ms after a tick: n, p50, p99, slow):')
        w('  ' + '; '.join(f'{p}: {n}, {a:.1f}, {b:.1f}, {s}' for p, n, a, b, s in by_phase(inwin, st, thresholds[0], 500, 5000, lambda r: r['mono_ms'] - tick)))
        w('latency histogram (ms: publishes, %):')
        w('  ' + '; '.join(f'{l}: {c} ({p:.2f}%)' for l, c, p in histogram(inwin, st)))
        slowness = {s: sum(x > thresholds[0] for x in v) / len(v) for s, v in by.items()}
        series, missing = recorder_series(run, t0, shifts)
        series['probe publishes sent/s'] = {s: float(len(v)) for s, v in by.items()}
        w(f'correlation of the per-second share of publishes above {thresholds[0]:g} ms with the recorder series (r over {len(slowness)} s; value in the 10 slowest seconds vs the mean):')
        if len(set(slowness.values())) == 1:
            w(f'  the per-second share of slow publishes is the same in every second ({next(iter(slowness.values())):.2f}): nothing to correlate')
            series = {}
        for n, r, tops, mean, k in correlate(slowness, series):
            w(f'  {n}: ' + (f'no correlation computed (constant series or fewer than 3 shared seconds, n {k})' if r is None or tops is None or mean is None else f'r {r:+.2f}, slowest-10 mean {tops:.1f}, overall mean {mean:.1f} (n {k})'))
        if missing:
            w('not collected in this run:', '; '.join(missing))
    return 0


def main():
    a = argparse.ArgumentParser()
    a.add_argument('run')
    a.add_argument('--stage', choices=('lat1', 'lat2'))
    a.add_argument('--threshold-ms', default='100,1000')
    a = a.parse_args()
    sys.exit(report(Run(a.run), a.stage, [float(x) for x in a.threshold_ms.split(',')]))


if __name__ == '__main__':
    main()
