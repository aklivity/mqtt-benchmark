import importlib.util
import io
import os
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location('thread_phase', os.path.join(HERE, 'thread-phase.py'))
tp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tp)


def tsv(passes, busy):
    """Passes every 100 ms from t=1000 of 4 workers; busy[rank] is the fraction of each interval the worker is on a cpu."""
    lines, on, runq, vol = [], {r: 0 for r in busy}, {r: 0 for r in busy}, {r: 0 for r in busy}
    for i in range(passes):
        t = 1000 + i * 100
        for rank, frac in busy.items():
            on[rank] += int(frac * 100e6)
            runq[rank] += int(0.05 * 100e6) if frac > 0.9 else 0
            vol[rank] += 10 if frac < 0.9 else 1
            lines.append('\t'.join(map(str, (t, rank, 500 + rank, on[rank], runq[rank], 1, vol[rank], 0))))
    return '\n'.join(['# header'] + lines)


class ThreadPhaseTest(unittest.TestCase):
    def test_intervals_percent_and_rejects_long_gaps(self):
        text = tsv(5, {0: 0.5, 1: 1.0})
        rows = tp.intervals(text, 70, 140)
        self.assertEqual(len(rows), 8)
        self.assertAlmostEqual([r for r in rows if r[1] == 0][0][2], 50.0)
        self.assertAlmostEqual([r for r in rows if r[1] == 1][0][3], 5.0)
        self.assertEqual(tp.intervals(text.replace('\n1300\t', '\n1900\t'), 70, 140)[0][0], 1100)

    def test_owner_group_and_phase_bins(self):
        rows = tp.intervals(tsv(21, {0: 1.0, 1: 0.9, 2: 0.2, 3: 0.1}), 70, 140)
        own = tp.owners(rows)
        self.assertEqual(own, {0, 1})
        table = tp.by_phase(rows, own)
        self.assertEqual(sorted(table), list(range(10)))
        self.assertAlmostEqual(table[0]['owners'], 95.0)
        self.assertAlmostEqual(table[0]['others'], 15.0)
        self.assertAlmostEqual(table[0]['sat'], 25.0)

    def test_capacity_curve_is_marked_as_an_estimate(self):
        rows = tp.intervals(tsv(21, {0: 0.5, 1: 0.5}), 70, 140)
        buf = io.StringIO()
        tp.capacity(rows, [0.5] + [0.5 / 9] * 9, 1000.0, lambda s: print(s, file=buf))
        text = buf.getvalue()
        self.assertIn('ESTIMATE', text)
        self.assertIn('    900 ', text)
        last = text.strip().splitlines()[-1].split()
        self.assertAlmostEqual(float(last[-1]), 0.5, places=1)


if __name__ == '__main__':
    unittest.main()
