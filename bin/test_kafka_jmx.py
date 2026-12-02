import importlib.util
import os
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location('kafka_jmx', os.path.join(HERE, 'kafka-jmx.py'))
kj = importlib.util.module_from_spec(spec)
spec.loader.exec_module(kj)

M = 'kafka.network:type=RequestMetrics'


def report(t, count, total_p99, idle_count, net_idle):
    return '\n'.join([
        f'time,"{t}"',
        f'{M},name=RequestsPerSec,request=Produce,version=13:Count,"{count}"',
        f'{M},name=RequestsPerSec,request=Produce,version=13:EventType,"requests"',
        f'{M},name=TotalTimeMs,request=Produce:99thPercentile,"{total_p99}"',
        f'{M},name=TotalTimeMs,request=Produce:50thPercentile,"1.0"',
        f'{M},name=TotalTimeMs,request=Produce:Max,"36.0"',
        f'{M},name=TotalTimeMs,request=Produce:Mean,"0.8"',
        f'{M},name=RequestQueueTimeMs,request=Produce:99thPercentile,"0.5"',
        f'kafka.network:type=SocketServer,name=NetworkProcessorAvgIdlePercent:Value,"{net_idle}"',
        f'kafka.server:type=KafkaRequestHandlerPool,name=RequestHandlerAvgIdlePercent:Count,"{idle_count}"',
        f'kafka.server:type=KafkaRequestHandlerPool,name=RequestHandlerAvgIdlePercent:RateUnit,"NANOSECONDS"', ''])


TEXT = 'Trying to connect to JMX url: x\n' + report(1000, 100, 4.0, 0, 0.9) + report(2000, 400, 6.0, 8_000_000_000, 0.8)


class KafkaJmxTest(unittest.TestCase):
    def test_parse_reports_and_drop_text_attributes(self):
        samples = kj.parse_jmx_csv(TEXT)
        self.assertEqual([t for t, _ in samples], [1000, 2000])
        self.assertEqual(samples[0][1]['TotalTimeMs:99thPercentile'], 4.0)
        self.assertEqual(samples[1][1]['RequestsPerSec:Count'], 400.0)
        self.assertNotIn('RequestsPerSec:EventType', samples[0][1])
        self.assertNotIn('RequestHandlerAvgIdlePercent:RateUnit', samples[0][1])

    def test_series_exact_per_interval_figures(self):
        s = kj.series(kj.parse_jmx_csv(TEXT), io_threads=16)
        self.assertEqual(s['kafka produce requests/s'], [(2000, 300.0)])
        # 8 s of idle time over 1 s x 16 threads = half of the handler time idle
        self.assertAlmostEqual(s['kafka request handlers idle share'][0][1], 0.5)
        self.assertEqual(s['kafka network threads idle share'], [(1000, 0.9), (2000, 0.8)])
        self.assertEqual(s['kafka produce TotalTimeMs p99'], [(1000, 4.0), (2000, 6.0)])
        self.assertEqual(s['kafka produce RequestQueueTimeMs p99'], [(1000, 0.5), (2000, 0.5)])

    def test_counter_reset_is_skipped_and_empty_input(self):
        s = kj.series(kj.parse_jmx_csv(report(1000, 500, 1, 10, 1) + report(2000, 10, 1, 5, 1)))
        self.assertNotIn('kafka produce requests/s', s)
        self.assertEqual(kj.series(kj.parse_jmx_csv('')), {})


if __name__ == '__main__':
    unittest.main()
