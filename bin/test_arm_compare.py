import gzip
import importlib.util
import json
import os
import tarfile
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location('arm_compare', os.path.join(HERE, 'arm-compare.py'))
ac = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ac)

T0 = 1_800_000_000_000
SECONDS = 60


def probe_log(slow):
    lines = [f'# probe-log v1 run=x qos=1 connections=10 start_wall_ms={T0} start_mono_ms=0 ticker_offset_ms=2370 ack_timeout_s=10.0',
             'conn,seq,send_wall_ms,send_mono_ms,phase_ms,lat1_ms,lat2_ms,flag']
    for s in range(SECONDS):
        for c in range(10):
            lat = 400.0 if s in slow else 2.0
            lines.append(f'{c},{s + 1},{T0 + s * 1000 + c * 90},{s * 1000 + c * 90},{c * 90},{lat},,ok')
    return '\n'.join(lines) + '\n'


def add(tar, name, text):
    data = text.encode()
    info = tarfile.TarInfo(name)
    info.size = len(data)
    import io
    tar.addfile(info, io.BytesIO(data))


def make_run(root, name, arm, slow, vol):
    d = os.path.join(root, name)
    os.makedirs(d)
    with open(os.path.join(d, 'summary.json'), 'w') as f:
        json.dump({'run_id': name, 'scenario': 'syn', 'arm': arm, 'kafka_msg_rate': 1000.0, 'worker_wakeup': arm}, f)
    with open(os.path.join(d, 'events.txt'), 'w') as f:
        f.write(f'{T0} t0\n{T0 + SECONDS * 1000} t1\n')
    with gzip.open(os.path.join(d, 'probe-log.csv.gz'), 'wt') as f:
        f.write(probe_log(slow))
    with gzip.open(os.path.join(d, 'gc.log.gz'), 'wt') as f:
        f.write('[2027-01-15T08:00:10.000+0000][10s][info][gc] GC(1) Pause Young (Normal) (G1 Evacuation Pause) 100M->10M(200M) 5.500ms\n')
    cpu = ''.join(f'{T0 + s * 1000}\tcpu\t{s * 50}\t0\t0\t{s * 50}\t0\t0\t0\t0\n' for s in range(SECONDS))
    threads = ''.join(f'{T0 + s * 1000}\t{2000 + w}\t{w}\tengine/worker#{w}\tS\t{s * 10}\t{s * 5}\t0\t0\t0\t{s * vol}\t{s * 3}\twait\n'
                      for s in range(SECONDS) for w in (1, 0))
    with tarfile.open(os.path.join(d, 'recorder-broker.tgz'), 'w:gz') as t:
        add(t, 'broker/cpustat.tsv', cpu)
        add(t, 'broker/threads.tsv', threads)
    return d


class ArmCompareTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def test_run_statistics(self):
        d = make_run(self.root, 'syn-off-20270115T080000Z', 'off', range(20, 23), 100)
        r = ac.collect(d, 100.0)
        self.assertEqual(r['arm'], 'off')
        self.assertEqual(r['publishes'], 600)
        self.assertEqual(r['slow_seconds'], 3)
        self.assertEqual(r['bursts'], 1)
        self.assertEqual(r['longest_burst_s'], 3)
        self.assertAlmostEqual(r['cpu_mean'], 50.0, places=1)

    def test_worker_deltas_by_creation_order(self):
        d = make_run(self.root, 'syn-on-20270115T080001Z', 'on', [], 100)
        r = ac.collect(d, 100.0)
        self.assertEqual(list(r['workers']), ['engine/worker#0', 'engine/worker#1'])
        cpu, vol, invol = r['workers']['engine/worker#0']
        self.assertAlmostEqual(cpu, (SECONDS - 1) * 15 / 100, places=2)
        self.assertAlmostEqual(vol, 100.0, places=0)
        self.assertAlmostEqual(invol, 3.0, places=0)

    def test_workers_with_truncated_names_are_told_apart_by_thread_id(self):
        rows = ''.join(f'{T0 + s * 1000}\t{3000 + w}\t{w}\tengine/worker#1\tS\t{s * 10}\t0\t0\t0\t0\t{s * 50}\t{s}\twait\n'
                       for s in range(10) for w in range(12))
        workers = ac.worker_deltas(rows, T0, T0 + 20000)
        self.assertEqual(len(workers), 12)
        self.assertEqual(list(workers)[:3], ['engine/worker#0', 'engine/worker#1', 'engine/worker#2'])
        self.assertAlmostEqual(sum(w[0] for w in workers.values()), 12 * 9 * 10 / 100, places=3)

    def test_overlap(self):
        self.assertTrue(ac.overlap([1, 3], [2, 4]))
        self.assertFalse(ac.overlap([1, 2], [3, 4]))
        self.assertIsNone(ac.overlap([None], [1]))

    def test_report_states_limits_and_ranges(self):
        a = [make_run(self.root, f'syn-off-2027011508000{i}Z', 'off', [], 100) for i in range(2)]
        b = [make_run(self.root, f'syn-on-2027011508001{i}Z', 'on', range(10, 40), 100) for i in range(2)]
        import io
        out = io.StringIO()
        ac.report([ac.collect(p, 100.0) for p in a + b], 100.0, out)
        text = out.getvalue()
        self.assertIn('off (2 runs)', text)
        self.assertIn('on (2 runs)', text)
        self.assertIn('No significance is claimed', text)
        row = [l for l in text.splitlines() if l.strip().startswith('seconds > threshold')][0]
        self.assertTrue(row.rstrip().endswith('NO'), row)

    def test_run_without_logs_shows_dashes(self):
        d = os.path.join(self.root, 'bare-20270115T080000Z')
        os.makedirs(d)
        r = ac.collect(d, 100.0)
        self.assertEqual(ac.fmt(r.get('p99')), '-')


if __name__ == '__main__':
    unittest.main()
