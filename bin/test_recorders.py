import importlib.util
import os
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))


def load(name):
    spec = importlib.util.spec_from_file_location(name.replace('-', '_'), os.path.join(HERE, name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class SocketTest(unittest.TestCase):
    def test_queue_stats_counts_established_sockets_of_the_port_only(self):
        sockets = load('record-sockets')
        lines = [
            '   0: 0100007F:1C0F 0200007F:9C40 01 00000010:00000020 00:00000000 00000000     0        0 1 1 0000 100 0 0 10 0',   # 7183, tx 16, rx 32
            '   1: 0100007F:1C0F 0200007F:9C41 01 00000000:00000000 00:00000000 00000000     0        0 2 1 0000 100 0 0 10 0',   # 7183, empty
            '   2: 0100007F:1C0F 0200007F:9C42 06 00000000:00000000 00:00000000 00000000     0        0 3 1 0000 100 0 0 10 0',   # TIME_WAIT
            '   3: 0100007F:1F90 0200007F:9C43 01 00000005:00000007 00:00000000 00000000     0        0 4 1 0000 100 0 0 10 0',   # another port
        ]
        self.assertEqual(sockets.queue_stats(lines, 7183), (2, 32, 32, 1, 16, 16, 1))

    def test_pairs_reads_name_value_line_pairs(self):
        sockets = load('record-sockets')
        with tempfile.NamedTemporaryFile('w', suffix='.snmp', delete=False) as f:
            f.write('Ip: A B\nIp: 1 2\nTcp: RetransSegs CurrEstab Other\nTcp: 7 100000 9\n')
        try:
            self.assertEqual(sockets.pairs(f.name, 'Tcp', ('RetransSegs', 'CurrEstab')), {'RetransSegs': '7', 'CurrEstab': '100000'})
        finally:
            os.unlink(f.name)


class KafkaSizesTest(unittest.TestCase):
    def test_active_segment_is_the_highest_base_offset(self):
        sizes = load('record-kafka-sizes')
        with tempfile.TemporaryDirectory() as d:
            for base, n in ((0, 100), (873213, 50), (1500000, 7)):
                open(os.path.join(d, '%020d.log' % base), 'wb').write(b'x' * n)
            open(os.path.join(d, '%020d.index' % 1500000), 'wb').write(b'y' * 999)
            self.assertEqual(sizes.active_segment(d), (1500000, 7))
            self.assertIsNone(sizes.active_segment(os.path.join(d, 'missing')))

    def test_partitions_matches_the_topic_name_exactly(self):
        sizes = load('record-kafka-sizes')
        with tempfile.TemporaryDirectory() as d:
            for n in ('mqtt-devices-0', 'mqtt-devices-15', 'mqtt-devices-retained-1', 'other-0'):
                os.mkdir(os.path.join(d, n))
            self.assertEqual(sorted(sizes.partitions(d, 'mqtt-devices')), [0, 15])


if __name__ == '__main__':
    unittest.main()
