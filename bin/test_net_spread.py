import importlib.util
import io
import os
import tarfile
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location('net_spread', os.path.join(HERE, 'net-spread.py'))
ns = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ns)

T0 = 1_800_000_000_000


def cpustat(hot):
    rows = []
    for s in (0, 10):
        for cpu in range(4):
            soft = s * 100 * (20 if cpu in hot else 0) // 100
            idle = s * 100 - soft
            rows.append(f'{T0 + s * 1000}\tcpu{cpu}\t0\t0\t0\t{idle}\t0\t0\t{soft}\t0')
    return '\n'.join(rows)


def softirqs(counts):
    return '\n'.join(f'{T0 + s * 1000}\tNET_RX:\t' + '\t'.join(str(c * s) for c in counts) for s in (0, 10))


def make_run(d, hot, counts=None):
    with open(os.path.join(d, 'events.txt'), 'w') as f:
        f.write(f'{T0} t0\n{T0 + 10000} t1\n')
    with tarfile.open(os.path.join(d, 'recorder-broker.tgz'), 'w:gz') as t:
        for name, text in [('broker/cpustat.tsv', cpustat(hot))] + ([('broker/softirqs.tsv', softirqs(counts))] if counts else []):
            data = text.encode()
            info = tarfile.TarInfo(name)
            info.size = len(data)
            t.addfile(info, io.BytesIO(data))


class NetSpreadTest(unittest.TestCase):
    def test_hot_cpus_and_net_rx_share(self):
        with tempfile.TemporaryDirectory() as d:
            make_run(d, {1, 3}, [5, 1000, 4, 1000])
            t0, t1 = ns.window(os.path.join(d, 'events.txt'))
            shares = ns.cpu_shares(ns.member(os.path.join(d, 'recorder-broker.tgz'), 'cpustat.tsv'), t0, t1)
            self.assertEqual(sorted(c for c, (_, s, _) in shares.items() if s > 5), [1, 3])
            self.assertAlmostEqual(shares[1][1], 20.0, places=1)
            share = ns.net_rx_share(ns.member(os.path.join(d, 'recorder-broker.tgz'), 'softirqs.tsv'), t0, t1, top=2)
            self.assertAlmostEqual(share, 100 * 2000 / 2009, places=1)

    def test_report_without_softirqs_says_so(self):
        with tempfile.TemporaryDirectory() as d:
            make_run(d, {0})
            out = io.StringIO()
            ns.report(d, out)
            self.assertIn('not recorded', out.getvalue())
            self.assertIn('cpus with softirq > 5%: 1 [0]', out.getvalue())


if __name__ == '__main__':
    unittest.main()
