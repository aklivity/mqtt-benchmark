#!/usr/bin/env python3
"""bin/puback-probe.py against a small in-process MQTT 3.1.1 server: every QoS must complete and be counted as acked."""
import asyncio
import json
import os
import subprocess
import sys
import threading
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))


def varint(n):
    out = bytearray()
    while True:
        b, n = n % 128, n // 128
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


async def read_packet(reader):
    first = (await reader.readexactly(1))[0]
    mult, n = 1, 0
    while True:
        b = (await reader.readexactly(1))[0]
        n += (b & 0x7f) * mult
        mult *= 128
        if not b & 0x80:
            break
    return first, await reader.readexactly(n)


class FakeBroker:
    def __init__(self):
        self.published = {0: 0, 1: 0, 2: 0}
        self.loop = asyncio.new_event_loop()
        self.ready = threading.Event()
        self.port = None
        threading.Thread(target=self.loop.run_forever, daemon=True).start()
        asyncio.run_coroutine_threadsafe(self.start(), self.loop)
        self.ready.wait(10)

    async def start(self):
        server = await asyncio.start_server(self.handle, '127.0.0.1', 0)
        self.port = server.sockets[0].getsockname()[1]
        self.ready.set()

    async def handle(self, reader, writer):
        try:
            while True:
                first, body = await read_packet(reader)
                kind = first >> 4
                if kind == 1:
                    writer.write(bytes([0x20, 2, 0, 0]))
                elif kind == 3:
                    qos = (first >> 1) & 3
                    self.published[qos] += 1
                    if qos:
                        topic_len = int.from_bytes(body[:2], 'big')
                        pid = body[2 + topic_len:4 + topic_len]
                        writer.write(bytes([0x40 if qos == 1 else 0x50, 2]) + pid)
                elif kind == 6:
                    writer.write(bytes([0x70, 2]) + body[:2])
                elif kind == 12:
                    writer.write(bytes([0xD0, 0]))
                elif kind == 14:
                    break
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()


class ProbeTest(unittest.TestCase):
    def run_probe(self, qos, log=None):
        broker = FakeBroker()
        env = dict(os.environ, **({'PROBE_LOG': log} if log else {}))
        out = subprocess.run([sys.executable, os.path.join(HERE, 'puback-probe.py'), '127.0.0.1', str(broker.port), '2', '2', 'test', '64',
                              str(qos)], check=True, capture_output=True, text=True, timeout=60, env=env)
        return json.loads(out.stdout), broker

    def test_every_qos_is_acked(self):
        for qos in (0, 1, 2):
            result, broker = self.run_probe(qos)
            self.assertEqual(result['qos'], qos)
            self.assertGreater(result['sent'], 0)
            self.assertEqual(result['acked'], result['sent'], f'qos {qos}')
            self.assertEqual(result['timed_out'], 0)
            self.assertIsNotNone(result['first_ack_ms'])
            self.assertEqual(broker.published[qos], result['sent'])


    def test_per_publish_log_has_a_row_per_publish_with_stages_and_phases(self):
        import tempfile
        for qos in (1, 2):
            with tempfile.TemporaryDirectory() as d:
                path = os.path.join(d, 'probe.csv')
                result, _ = self.run_probe(qos, log=path)
                lines = open(path).read().splitlines()
                self.assertTrue(lines[0].startswith('# probe-log v1 run=test qos=%d connections=2' % qos))
                self.assertIn('ticker_offset_ms=2370', lines[0])
                self.assertEqual(lines[1], 'conn,seq,send_wall_ms,send_mono_ms,phase_ms,lat1_ms,lat2_ms,flag')
                ports = [l for l in lines[2:] if l.startswith('# conn_port ')]
                self.assertEqual(len(ports), 2)
                self.assertRegex(ports[0], r'^# conn_port \d+ 127\.0\.0\.1:\d+$')
                rows = [l.split(',') for l in lines[2:] if not l.startswith('#')]
                self.assertEqual(len(rows), result['sent'])
                self.assertTrue(all(r[7] == 'ok' and r[5] != '' for r in rows))
                self.assertTrue(all((r[6] != '') == (qos == 2) for r in rows))
                phases = {int(r[0]): [float(x[4]) for x in rows if x[0] == r[0]] for r in rows}
                for conn, ph in phases.items():   # a connection keeps its phase inside the second
                    self.assertLess(max(ph) - min(ph), 150, f'conn {conn} phase drifted: {ph}')
                self.assertNotEqual(round(phases[0][0] / 50), round(phases[1][0] / 50) + 0.5)
                seqs = sorted(int(r[1]) for r in rows if r[0] == '0')
                self.assertEqual(seqs, list(range(1, len(seqs) + 1)))


if __name__ == '__main__':
    unittest.main()
