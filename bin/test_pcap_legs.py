import gzip
import importlib.util
import io
import os
import struct
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location('pcap_legs', os.path.join(HERE, 'pcap-legs.py'))
pl = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pl)

ZILLA, CLIENT, KAFKA = (10, 0, 0, 1), (10, 0, 0, 2), (10, 0, 0, 3)


def packet(ts, src, sport, dst, dport, seq, ack, payload=b'', flags=0x18, snap=96):
    tcp = struct.pack('>HHIIBBHHH', sport, dport, seq, ack, 5 << 4, flags, 64, 0, 0)
    total = 20 + len(tcp) + len(payload)
    ip = struct.pack('>BBHHHBBH4s4s', 0x45, 0, total, 0, 0, 64, 6, 0, bytes(src), bytes(dst))
    frame = b'\0' * 12 + b'\x08\x00' + ip + tcp + payload
    return ts, frame[:snap], len(frame)


def write_pcap(path, packets):
    buf = io.BytesIO()
    buf.write(struct.pack('<IHHiIII', 0xA1B2C3D4, 2, 4, 0, 0, 96, 1))
    for ts, frame, _ in packets:
        sec = int(ts)
        buf.write(struct.pack('<IIII', sec, int((ts - sec) * 1e6), len(frame), len(frame)))
        buf.write(frame)
    with gzip.open(path, 'wb') as f:
        f.write(buf.getvalue())


def publish(ts, sport, seq, size=1000):
    return packet(ts, CLIENT, sport, ZILLA, 7183, seq, 1, b'\x30\xe8\x07' + b'x' * (size - 3))


def puback(ts, sport, seq):
    return packet(ts, ZILLA, 7183, CLIENT, sport, seq, 1, b'\x40\x02\x00\x01')


class PcapLegsTest(unittest.TestCase):
    def read(self, packets):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'x.pcap.gz')
            write_pcap(path, packets)
            return list(pl.read_packets(path))

    def test_mqtt_publish_to_puback_latency_per_flow(self):
        pk = self.read([publish(100.000, 5000, 1), publish(100.010, 5001, 1), puback(100.003, 5000, 1), puback(100.250, 5001, 1),
                        publish(101.000, 5000, 1001), puback(101.002, 5000, 5)])
        lat = pl.mqtt_latencies(pk, 7183)
        got = sorted((round(l, 1), f[1]) for _, l, f in lat)
        self.assertEqual(got, [(2.0, 5000), (3.0, 5000), (240.0, 5001)])

    def test_tcp_anomalies_retransmission_out_of_order_and_dup_acks(self):
        pk = self.read([
            packet(1.0, CLIENT, 5000, ZILLA, 7183, 1000, 1, b'a' * 100),
            packet(1.1, CLIENT, 5000, ZILLA, 7183, 1200, 1, b'b' * 100),       # skips 1100: a hole
            packet(1.2, CLIENT, 5000, ZILLA, 7183, 1100, 1, b'c' * 100),       # arrives late: out of order
            packet(1.3, CLIENT, 5000, ZILLA, 7183, 1000, 1, b'a' * 100),       # same range again: retransmission
            packet(2.0, ZILLA, 7183, CLIENT, 5000, 1, 1100, flags=0x10),
            packet(2.1, ZILLA, 7183, CLIENT, 5000, 1, 1100, flags=0x10),
            packet(2.2, ZILLA, 7183, CLIENT, 5000, 1, 1100, flags=0x10),
            packet(2.3, ZILLA, 7183, CLIENT, 5000, 1, 1100, flags=0x10)])
        c = pl.tcp_anomalies(pk, 7183)[(CLIENT and '10.0.0.2', 5000)]
        self.assertEqual((c['retrans'], c['ooo'], c['dupack'], c['dupack3']), (1, 1, 3, 1))

    def kafka_request(self, ts, sport, seq, corr, size=3000):
        header = struct.pack('>IhhI', size, 0, 9, corr)
        body = header + b'\0' * (size + 4 - len(header))
        return [packet(ts, ZILLA, sport, KAFKA, 9092, seq, 1, body[:1400]), packet(ts + 0.001, ZILLA, sport, KAFKA, 9092, seq + 1400, 1, body[1400:2800]),
                packet(ts + 0.002, ZILLA, sport, KAFKA, 9092, seq + 2800, 1, body[2800:])], seq + len(body)

    def test_kafka_request_response_pairs_by_correlation_id(self):
        pk, nxt = [], 5000
        for corr, t in ((11, 10.0), (12, 10.1)):
            req, nxt = self.kafka_request(t, 40000, nxt, corr)
            pk += req
        pk.append(packet(10.012, KAFKA, 9092, ZILLA, 40000, 900, nxt, struct.pack('>II', 10, 11) + b'\0' * 6))
        pk.append(packet(10.45, KAFKA, 9092, ZILLA, 40000, 914, nxt, struct.pack('>II', 10, 12) + b'\0' * 6))
        ex = pl.kafka_exchanges(self.read(pk), 9092)
        got = sorted((e[4], round((e[2] - e[1]) * 1000)) for e in ex)
        self.assertEqual(got, [(11, 10), (12, 348)])
        self.assertEqual(round((ex[0][1] - ex[0][0]) * 1000), 2)   # the request took 2 ms to leave the host

    def test_produce_request_sizes_by_phase_of_the_second(self):
        pk, nxt = [], 5000
        for corr, t, size in ((11, 10.05, 3000), (12, 10.12, 3000), (13, 11.15, 3000), (14, 11.43, 3000)):
            req, nxt = self.kafka_request(t, 40000, nxt, corr, size)
            pk += req
            pk.append(packet(t + 0.01, KAFKA, 9092, ZILLA, 40000, 900 + corr * 20, nxt, struct.pack('>II', 10, corr) + b'\0' * 6))
        ex = pl.kafka_exchanges(self.read(pk), 9092, with_size=True)
        self.assertEqual(sorted(e[7] for e in ex), [3004] * 4)
        table = pl.produce_size_phases(ex)
        self.assertEqual({b: v[0] for b, v in table.items()}, {0: 1, 1: 2, 4: 1})
        self.assertEqual(table[1][1], 6008)

    def test_data_gaps_on_busy_flows_only(self):
        pk = [packet(1 + i * 0.01, ZILLA, 40000, KAFKA, 9092, 1 + i * 10, 1, b'x' * 10) for i in range(30)]
        pk.append(packet(1.29 + 0.5, ZILLA, 40000, KAFKA, 9092, 5000, 1, b'x' * 10))
        gaps = pl.data_gaps(self.read(pk), 9092, 0.1)
        self.assertEqual(len(gaps), 1)
        self.assertAlmostEqual(gaps[0][0], 500, delta=15)
        quiet = [packet(1 + i, CLIENT, 5000, ZILLA, 7183, 1 + i * 10, 1, b'x' * 10) for i in range(5)]
        self.assertEqual(pl.data_gaps(self.read(quiet), 7183, 0.1), [])

    def test_report_runs_end_to_end(self):
        with tempfile.TemporaryDirectory() as d:
            a, b = os.path.join(d, 'probe.pcap.gz'), os.path.join(d, 'kafka.pcap.gz')
            write_pcap(a, [publish(1.0, 5000, 1), puback(1.004, 5000, 1)])
            req, nxt = self.kafka_request(2.0, 40000, 1000, 7)
            write_pcap(b, req + [packet(2.05, KAFKA, 9092, ZILLA, 40000, 1, nxt, struct.pack('>II', 10, 7) + b'\0' * 6)])
            out = io.StringIO()
            pl.report(a, b, 7183, 9092, 100.0, 100.0, out)
            text = out.getvalue()
            self.assertIn('PUBLISH in -> ack out', text)
            self.assertIn('1 request/response pairs matched', text)


if __name__ == '__main__':
    unittest.main()
