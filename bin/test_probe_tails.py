import gzip
import importlib.util
import io
import os
import random
import tarfile
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location('probe_tails', os.path.join(HERE, 'probe-tails.py'))
pt = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pt)

T0 = 1_800_000_000_000
BURST = range(60, 63)


def synthetic_log(conns=100, seconds=120, qos=1):
    """Latency 2 ms, except 500 ms for every connection in seconds 60-62 (a burst) and 150 ms for connection 7 all the time."""
    lines = [f'# probe-log v1 run=syn qos={qos} connections={conns} start_wall_ms={T0} start_mono_ms=0 ticker_offset_ms=2370 ack_timeout_s=10.0',
             'conn,seq,send_wall_ms,send_mono_ms,phase_ms,lat1_ms,lat2_ms,flag']
    rnd = random.Random(1)
    for c in range(conns):
        phase = rnd.random() * 1000
        for s in range(seconds):
            mono = s * 1000 + phase
            lat = 500.0 if s in BURST else (150.0 if c == 7 else 2.0)
            lines.append(f'{c},{s + 1},{T0 + mono:.3f},{mono:.3f},{phase:.3f},{lat:.3f},{(lat + 1) if qos == 2 else ""},ok')
    return '\n'.join(lines) + '\n'


def make_run(directory, with_log=True, with_recorder=True):
    with open(os.path.join(directory, 'events.txt'), 'w') as f:
        f.write(f'{T0 - 1000} run_start\n{T0} t0\n{T0 + 119000} t1\n')
    if with_log:
        with gzip.open(os.path.join(directory, 'probe-log.csv.gz'), 'wt') as f:
            f.write(synthetic_log())
    if with_recorder:
        rows = ''.join(f'{T0 + s * 1000}\t1000\t17179869184\t1000\t{500 if s in BURST else 50}\n' for s in range(-5, 125))
        with tarfile.open(os.path.join(directory, 'recorder-broker.tgz'), 'w:gz') as tar:
            data = rows.encode()
            info = tarfile.TarInfo('tmpfs/tmpfs-produce.tsv')
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))


class AnalysisTest(unittest.TestCase):
    def setUp(self):
        self.header, self.rows = pt.parse_probe_log(synthetic_log())

    def test_parse_reads_header_and_every_row(self):
        self.assertEqual(self.header['qos'], '1')
        self.assertEqual(self.header['ticker_offset_ms'], '2370')
        self.assertEqual(len(self.rows), 100 * 120)
        self.assertIsNone(self.rows[0]['lat2'])

    def test_burst_seconds_are_found_and_joined(self):
        by = pt.per_second(self.rows, 'lat1', T0)
        slow = pt.slow_seconds(by, 400, 'max')
        self.assertEqual(slow, [60, 61, 62])
        self.assertEqual(pt.bursts(slow), [(60, 3)])
        self.assertEqual(pt.bursts([5, 6, 40]), [(5, 2), (40, 1)])

    def test_the_slow_connection_and_the_burst_are_told_apart(self):
        pc = pt.by_connection(self.rows, 'lat1', 100)
        self.assertEqual(pc[0][0], 7)                     # connection 7 has the most publishes above 100 ms
        total, seconds, share = pt.smear_share(self.rows, 'lat1', T0, 100, worst=3)
        self.assertEqual(seconds, 120)                    # connection 7 is slow in every second
        self.assertGreater(share, 0.5)                    # the three burst seconds hold most of the slow publishes
        _, _, burst_only = pt.smear_share(self.rows, 'lat1', T0, 400, worst=3)
        self.assertEqual(burst_only, 1.0)

    def test_histogram_counts_every_publish(self):
        h = pt.histogram(self.rows, 'lat1')
        self.assertEqual(sum(c for _, c, _ in h), len(self.rows))
        self.assertEqual(dict((l, c) for l, c, _ in h)['2-5'], 100 * 117 - 117)   # 2 ms: all but connection 7 outside the burst

    def test_pearson_and_correlate(self):
        self.assertAlmostEqual(pt.pearson([1, 2, 3, 4], [2, 4, 6, 8]), 1.0)
        self.assertIsNone(pt.pearson([1, 1, 1], [1, 2, 3]))
        slowness = {s: (1.0 if s in BURST else 0.0) for s in range(100)}
        series = {'files': {s: (500.0 if s in BURST else 50.0) for s in range(100)}, 'flat': {s: 5.0 for s in range(100)}}
        out = {n: r for n, r, *_ in pt.correlate(slowness, series)}
        self.assertAlmostEqual(out['files'], 1.0)
        self.assertIsNone(out['flat'])

    def test_phase_bins_show_the_connection_phase(self):
        bins = pt.by_phase(self.rows, 'lat1', 100)
        self.assertEqual(sum(n for _, n, *_ in bins), len(self.rows))


class GcLogTest(unittest.TestCase):
    def test_collector_pause_and_safepoint_lines(self):
        gc = '[2026-12-02T08:10:11.500+0000][info][gc] GC(12) Pause Young (Normal) (G1 Evacuation Pause) 25M->12M(100M) 5.123ms'
        sp = '[2026-12-02T08:10:12.250+0000][info][safepoint] Safepoint "G1CollectForAllocation", Time since last: 1000 ns, Reaching safepoint: 123456 ns, At safepoint: 2345678 ns, Total: 2469134 ns'
        t1, v1 = pt.parse_gc_line(gc)
        t2, v2 = pt.parse_gc_line(sp)
        self.assertAlmostEqual(v1, 5.123)
        self.assertAlmostEqual(v2, 2.469134)
        self.assertAlmostEqual(t2 - t1, 750.0)
        self.assertIsNone(pt.parse_gc_line('[2026-12-02T08:10:12.250+0000][info][gc] using G1'))


class ReportTest(unittest.TestCase):
    def run_report(self, **kw):
        with tempfile.TemporaryDirectory() as d:
            make_run(d, **kw)
            out = io.StringIO()
            pt.report(pt.Run(d), None, [100.0, 1000.0], out)
            return out.getvalue()

    def test_report_finds_the_burst_and_correlates_it(self):
        text = self.run_report()
        self.assertIn('seconds with max > 100 ms: 119 of 119', text)
        self.assertIn('seconds with max > 1000 ms: 0 of 119', text)
        self.assertIn('bursts of consecutive seconds (max > 100 ms): 1', text)
        self.assertIn('produce tmpfs new files/s: r +', text)
        self.assertIn('not collected in this run:', text)
        self.assertIn('broker cpustat', text)

    def test_an_old_run_without_the_log_says_so(self):
        with tempfile.TemporaryDirectory() as d:
            make_run(d, with_log=False, with_recorder=False)
            out = io.StringIO()
            self.assertEqual(pt.report(pt.Run(d), None, [100.0], out), 1)
            self.assertIn('predates the per-publish log', out.getvalue())


if __name__ == '__main__':
    unittest.main()
