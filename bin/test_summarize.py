#!/usr/bin/env python3
"""Rates in summary.json come from the clients' own read times and from the slope of the Kafka offset series."""
import io
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))


def build_run(directory, window_s=722, read_gap_ms=(721000, 721500)):
    os.makedirs(os.path.join(directory, 'metrics'))
    t0 = 1_000_000_000_000
    json.dump({'run_id': 'r', 'mode': 'pubsub', 'window_s': window_s, 'broker': {}, 'broker_cpu': 0, 'broker_mem': 0,
               'kafka_cpu': 0, 'broker_tcp_connections': 0, 'broker_restarts': 0, 'broker_errors': 0, 'connected': 0,
               'subscribed': 0, 'k0': 0, 'k1': 0}, open(os.path.join(directory, 'run-values.json'), 'w'))
    open(os.path.join(directory, 'events.txt'), 'w').write(f'{t0} t0\n{t0 + 720000} t1\n')
    for host, gap in zip(('0', '1'), read_gap_ms):
        for label, ms, count in (('t0', t0, 0), ('t1', t0 + gap, 50000 * gap // 1000)):
            open(os.path.join(directory, 'metrics', f'pub-{host}-{label}.txt'), 'w').write(f'pub {count}\n# read_ms {ms}\n')
    rows = ''.join(f'{t0 + s * 10000}\t{t0 + s * 10000 + 200}\tmqtt-devices\t{p}\t{int((s * 10000 + 100) * 6.25)}\n'
                   for s in range(-2, 75) for p in range(16))
    data = rows.encode()
    with tarfile.open(os.path.join(directory, 'recorder-kafka.tgz'), 'w:gz') as tar:
        info = tarfile.TarInfo('rec/offsets/offsets.tsv')
        info.size = len(data)
        tar.addfile(info, io.BytesIO(data))


class SummarizeTest(unittest.TestCase):
    def test_client_rate_uses_read_times(self):
        with tempfile.TemporaryDirectory() as d:
            build_run(d)
            scenario = os.path.join(d, 's.env')
            open(scenario, 'w').write('NAME=s\nPUBLISHERS=100000\nSUBSCRIBERS=0\nQOS=1\nPAYLOAD_BYTES=1024\nKAFKA_TOPIC=mqtt-devices\n')
            out = subprocess.run([sys.executable, '-I', os.path.join(HERE, 'summarize.py'), d, scenario], check=True, capture_output=True, text=True)
            summary = json.loads(out.stdout)
            self.assertEqual(summary['sent_msg_rate'], 100000.0)
            self.assertNotEqual(summary['sent_msg_rate_coarse'], summary['sent_msg_rate'])
            self.assertAlmostEqual(summary['kafka_msg_rate'], 100000.0, delta=1500)


    def test_idle_phase_reports_probe_in_kafka_and_resumed_rates(self):
        with tempfile.TemporaryDirectory() as d:
            build_run(d)
            t0 = 1_000_000_000_000
            with open(os.path.join(d, 'events.txt'), 'a') as f:
                f.write(f'{t0 + 100000} resume_t0\n{t0 + 400000} resume_t1\n')
            for host in ('0', '1'):
                for label, ms, count in (('r0', t0 + 100000, 1000), ('r1', t0 + 400000, 1000 + 50000 * 300)):
                    open(os.path.join(d, 'metrics', f'pub-{host}-{label}.txt'), 'w').write(f'pub {count}\n# read_ms {ms}\n')
            json.dump({'mode': 'pause', 'gap_s': 45, 'probe': {'qos': 1, 'connections': 100, 'sent': 3000, 'acked': 3000},
                       'kafka_end_offsets_before_probe': 5000, 'kafka_end_offsets_after_probe': 8000}, open(os.path.join(d, 'idle.json'), 'w'))
            scenario = os.path.join(d, 's.env')
            open(scenario, 'w').write('NAME=s\nPUBLISHERS=100000\nSUBSCRIBERS=0\nQOS=1\nPAYLOAD_BYTES=1024\nKAFKA_TOPIC=mqtt-devices\n')
            out = subprocess.run([sys.executable, '-I', os.path.join(HERE, 'summarize.py'), d, scenario], check=True, capture_output=True, text=True)
            idle = json.loads(out.stdout)['idle_phase']
            self.assertTrue(idle['probe_all_in_kafka'])
            self.assertEqual(idle['probe_kafka_records_added'], 3000)
            self.assertEqual(idle['resumed_sent_msg_rate'], 100000.0)
            self.assertIsNotNone(idle['resumed_kafka_msg_rate'])


    def test_end_probe_passes_only_when_every_publish_is_acked(self):
        for acked, expect in ((50, True), (47, False)):
            with tempfile.TemporaryDirectory() as d:
                build_run(d)
                json.dump({'qos': 1, 'connections': 10, 'sent': 50, 'acked': acked, 'timed_out': 50 - acked, 'connect_failed': 0,
                           'disconnected': 0, 'ack_timeout_s': 10.0, 'first_ack_ms': 12.5, 'p50_ms': 2.0, 'p99_ms': 9.0, 'max_ms': 12.0},
                          open(os.path.join(d, 'puback-probe-end.json'), 'w'))
                v = json.load(open(os.path.join(d, 'run-values.json')))
                open(os.path.join(d, f"{v['broker']}.log"), 'w').write(
                    '2026 x BINDING_KAFKA_PRODUCE_ERROR Produce error (56)\n2026 org.agrona.concurrent.AgentTerminationException: boom\n'
                    '2026 java.lang.IndexOutOfBoundsException\n')
                scenario = os.path.join(d, 's.env')
                open(scenario, 'w').write('NAME=s\nPUBLISHERS=100000\nSUBSCRIBERS=0\nQOS=1\nPAYLOAD_BYTES=1024\nKAFKA_TOPIC=mqtt-devices\n')
                out = subprocess.run([sys.executable, '-I', os.path.join(HERE, 'summarize.py'), d, scenario], check=True, capture_output=True,
                                     text=True)
                end = json.loads(out.stdout)['end_probe']
                self.assertEqual(end['passed'], expect)
                self.assertEqual(end['worker_deaths'], 1)
                self.assertEqual(end['broker_log_exception_lines'], 2)
                self.assertEqual(end['broker_log_error_event_lines'], 1)


    def test_arm_and_live_properties_are_reported(self):
        with tempfile.TemporaryDirectory() as d:
            build_run(d)
            v = json.load(open(os.path.join(d, 'run-values.json')))
            v['arm'] = 'pr3606-wakeup-on'
            json.dump(v, open(os.path.join(d, 'run-values.json'), 'w'))
            with open(os.path.join(d, 'versions.txt'), 'w') as f:
                f.write('broker=zilla\nbroker_cmdline=/opt/java/bin/java -m x/y.ZillaMain start -e -v '
                        '-Pzilla.engine.worker.wakeup=true -Pzilla.binding.kafka.cache.produce.segment.bytes=8388608 \n')
            scenario = os.path.join(d, 's.env')
            open(scenario, 'w').write('NAME=s\nPUBLISHERS=100000\nSUBSCRIBERS=0\nQOS=1\nPAYLOAD_BYTES=1024\nKAFKA_TOPIC=mqtt-devices\n')
            out = json.loads(subprocess.run([sys.executable, '-I', os.path.join(HERE, 'summarize.py'), d, scenario], check=True,
                                            capture_output=True, text=True).stdout)
            self.assertEqual(out['arm'], 'pr3606-wakeup-on')
            self.assertEqual(out['worker_wakeup'], 'true')
            self.assertEqual(out['broker_properties']['zilla.binding.kafka.cache.produce.segment.bytes'], '8388608')


if __name__ == '__main__':
    unittest.main()
