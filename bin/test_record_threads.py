import importlib.util
import os
import tempfile
import threading
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location('record_threads', os.path.join(HERE, 'record-threads.py'))
rt = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rt)


def make_proc(root, pid, threads):
    os.makedirs(f'{root}/{pid}')
    with open(f'{root}/{pid}/cmdline', 'wb') as f:
        f.write(b'java\0-cp\0ZillaMain\0')
    for tid, (comm, sched, vol, invol) in threads.items():
        d = f'{root}/{pid}/task/{tid}'
        os.makedirs(d)
        with open(f'{d}/comm', 'w') as f:
            f.write(comm + '\n')
        with open(f'{d}/schedstat', 'w') as f:
            f.write(sched + '\n')
        with open(f'{d}/status', 'w') as f:
            f.write(f'Name:\t{comm}\nvoluntary_ctxt_switches:\t{vol}\nnonvoluntary_ctxt_switches:\t{invol}\n')


class RecordThreadsTest(unittest.TestCase):
    def test_parsers(self):
        self.assertEqual(rt.parse_schedstat('1500 20 3\n'), (1500, 20, 3))
        self.assertEqual(rt.parse_switches('Name:\tx\nvoluntary_ctxt_switches:\t7\nnonvoluntary_ctxt_switches:\t2\n'), (7, 2))

    def test_finds_the_process_and_ranks_workers_by_thread_id(self):
        with tempfile.TemporaryDirectory() as d:
            make_proc(d, 41, {
                300: ('engine/worker#1', '30 3 1', 1, 0), 100: ('engine/worker#0', '10 1 1', 5, 6),
                200: ('GC Thread#0', '99 9 9', 0, 0), 301: ('engine/worker#1', '31 3 1', 2, 0)})
            self.assertEqual(rt.find_pid('ZillaMain', d), 41)
            self.assertIsNone(rt.find_pid('nothing-like-it', d))
            tids = rt.worker_tids(41, 'engine/worker', d)
            self.assertEqual(tids, [100, 300, 301])
            rows = rt.sample(41, tids, 1234, d)
            self.assertEqual(rows[0], (1234, 0, 100, 10, 1, 1, 5, 6))
            self.assertEqual([r[1] for r in rows], [0, 1, 2])

    def test_a_thread_that_is_gone_is_left_out(self):
        with tempfile.TemporaryDirectory() as d:
            make_proc(d, 41, {100: ('engine/worker#0', '10 1 1', 0, 0)})
            self.assertEqual(rt.sample(41, [100, 101], 5, d)[0][2], 100)
            self.assertEqual(len(rt.sample(41, [100, 101], 5, d)), 1)

    def test_run_writes_rows_until_stop(self):
        with tempfile.TemporaryDirectory() as d, tempfile.TemporaryDirectory() as out:
            make_proc(d, 41, {100: ('engine/worker#0', '10 1 1', 0, 0)})
            t = threading.Thread(target=rt.run, args=(out, 20, 'ZillaMain', 'engine/worker', d))
            t.start()
            time.sleep(0.3)
            open(f'{out}/stop', 'w').close()
            t.join(5)
            lines = [l for l in open(f'{out}/threads-100ms.tsv') if not l.startswith('#')]
            self.assertGreaterEqual(len(lines), 5)
            self.assertTrue(os.path.exists(f'{out}/done'))
            self.assertEqual(lines[0].split('\t')[1:3], ['0', '100'])


if __name__ == '__main__':
    unittest.main()
