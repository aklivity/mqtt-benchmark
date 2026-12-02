#!/usr/bin/env python3
import importlib.util
import os
import struct
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))


def load(name):
    spec = importlib.util.spec_from_file_location(name.replace('-', '_'), os.path.join(HERE, name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class BudgetsTest(unittest.TestCase):
    def test_entries_reads_used_entries_of_every_file(self):
        sampler = load('budgets-sampler')
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, '.zilla', 'engine'))
            for worker, remaining in ((0, 1000), (1, 900)):
                with open(os.path.join(d, '.zilla', 'engine', f'budgets{worker}'), 'wb') as f:
                    f.write(struct.pack('<qqq', 0, 0, 0).ljust(64, b'\0'))
                    f.write(struct.pack('<qqq', 7, remaining, 2).ljust(64, b'\0'))
            rows = sorted(sampler.entries(d))
            self.assertEqual(rows, [('budgets0', 1, 7, 1000, 2), ('budgets1', 1, 7, 900, 2)])

    def test_produce_series_picks_entries_that_start_at_capacity_over_workers(self):
        summary = load('budgets-summary')
        rows = [(1, 'budgets0', 1, 7, 500, 0), (1, 'budgets0', 2, 9, 32768, 0), (2, 'budgets0', 1, 7, 300, 1)]
        found = summary.produce_series(rows, 1000, 2)
        self.assertEqual(list(found), [('budgets0', 1, 7)])
        self.assertEqual(found[('budgets0', 1, 7)], [(1, 500, 0), (2, 300, 1)])


    def test_fast_mode_reads_only_the_produce_entries_at_known_offsets(self):
        sampler = load('budgets-sampler')
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, '.zilla', 'engine'))
            path = os.path.join(d, '.zilla', 'engine', 'budgets0')
            with open(path, 'wb') as f:
                f.write(struct.pack('<qqq', 5, 402653184, 0).ljust(64, b'\0'))     # produce budget
                f.write(struct.pack('<qqq', 9, 32768, 0).ljust(64, b'\0'))         # stream credit
            rows = list(sampler.entries(d))
            tracked = sampler.tracked_entries(d, rows)
            self.assertEqual(tracked, {(path, 0): 5})
            with open(path, 'r+b') as f:
                f.write(struct.pack('<qqq', 5, 400000000, 2))
            self.assertEqual(sampler.read_entry(path, 0, 5), ('budgets0', 0, 5, 400000000, 2))
            self.assertIsNone(sampler.read_entry(path, 0, 6))                     # another id at that offset: not the tracked budget


    def test_capacity_is_detected_from_the_first_sample(self):
        summary = load('budgets-summary')
        rows = [(1, 'budgets0', 1, 7, 402653184, 0), (1, 'budgets1', 1, 8, 402653184, 0), (1, 'budgets0', 2, 9, 32768, 0), (2, 'budgets0', 1, 7, 300, 1)]
        self.assertEqual(summary.detect_capacity(rows, 2), 402653184 * 2)
        self.assertIsNone(summary.detect_capacity([(1, 'budgets0', 2, 9, 32768, 0)], 2))


if __name__ == '__main__':
    unittest.main()
