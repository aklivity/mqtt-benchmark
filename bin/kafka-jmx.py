#!/usr/bin/env python3
"""Kafka broker Produce stage metrics from bin/record-kafka-jmx.sh (JmxTool csv): parser and per-second series.

Usage: kafka-jmx.py <jmx.csv | run dir | recorder-kafka.tgz> [--io-threads 16]
Per report it holds, for request=Produce, the six stage histograms (TotalTimeMs = RequestQueueTimeMs + LocalTimeMs + RemoteTimeMs + ResponseQueueTimeMs +
ResponseSendTimeMs, with throttle time not counted), the request rate meter, NetworkProcessorAvgIdlePercent and RequestHandlerAvgIdlePercent.
What the figures mean (Kafka's yammer metrics):
  * the stage histograms keep a biased reservoir that decays over about five minutes, so their percentiles, Mean and Max describe the recent minutes, not
    the one interval; they show a level that moves slowly and are not per-second latencies. Only the Count (requests) is exact per interval.
  * RequestQueueTimeMs: waiting for a request handler thread; LocalTimeMs: the leader's append (and flush when it applies); RemoteTimeMs: waiting for the
    followers (about 0 with one replica); ResponseQueueTimeMs: waiting for a network thread to send the response; ResponseSendTimeMs: sending it.
  * NetworkProcessorAvgIdlePercent is a gauge of the idle share (0-1) of the network threads; the RequestHandlerAvgIdlePercent Count grows by the idle
    nanoseconds of all handler threads, so the idle share of an interval is delta(Count) / (interval ns x io threads).
"""
import argparse
import collections
import gzip
import io
import os
import re
import sys
import tarfile

STAGES = ['RequestQueueTimeMs', 'LocalTimeMs', 'RemoteTimeMs', 'ResponseQueueTimeMs', 'ResponseSendTimeMs', 'TotalTimeMs']
HISTOGRAM_ATTRIBUTES = {'50thPercentile': 'p50', '99thPercentile': 'p99', 'Max': 'max', 'Mean': 'mean'}


def parse_jmx_csv(text):
    """[(epoch ms of the Kafka host, {'<name>:<Attribute>': float})], one per report; non-numeric attributes (EventType, RateUnit) are dropped."""
    out, cur = [], None
    for line in text.splitlines():
        if line.startswith('time,'):
            cur = (int(line.split(',', 1)[1].strip('"')), {})
            out.append(cur)
        elif cur is not None and line.startswith('kafka.') and ',"' in line:
            key, _, value = line.rpartition(',"')
            try:
                cur[1][short_key(key)] = float(value.rstrip('"'))
            except ValueError:
                pass
    return out


def short_key(mbean_attribute):
    """'kafka.network:type=RequestMetrics,name=TotalTimeMs,request=Produce:99thPercentile' -> 'TotalTimeMs:99thPercentile' (the version is dropped)."""
    mbean, _, attribute = mbean_attribute.rpartition(':')
    name = re.search(r'name=([A-Za-z]+)', mbean)
    return f'{name.group(1) if name else mbean}:{attribute}'


def series(samples, io_threads=16):
    """{series name: [(epoch ms, value)]}: per stage p50/p99/max/mean (reservoir levels), requests/s (exact), idle shares (exact per interval)."""
    out = collections.defaultdict(list)
    previous = None
    for t, values in samples:
        for stage in STAGES:
            for attribute, label in HISTOGRAM_ATTRIBUTES.items():
                v = values.get(f'{stage}:{attribute}')
                if v is not None:
                    out[f'kafka produce {stage} {label}'].append((t, v))
        if 'NetworkProcessorAvgIdlePercent:Value' in values:
            out['kafka network threads idle share'].append((t, values['NetworkProcessorAvgIdlePercent:Value']))
        if previous is not None and t > previous[0]:
            dt = (t - previous[0]) / 1000.0
            count, before = values.get('RequestsPerSec:Count'), previous[1].get('RequestsPerSec:Count')
            if count is not None and before is not None and count >= before:
                out['kafka produce requests/s'].append((t, (count - before) / dt))
            idle, before = values.get('RequestHandlerAvgIdlePercent:Count'), previous[1].get('RequestHandlerAvgIdlePercent:Count')
            if idle is not None and before is not None and idle >= before:
                out['kafka request handlers idle share'].append((t, (idle - before) / (dt * 1e9 * io_threads)))
        previous = (t, values)
    return dict(out)


def read_csv(path):
    if os.path.isdir(path):
        path = os.path.join(path, 'jmx.csv')
    if path.endswith(('.tgz', '.tar.gz')):
        with tarfile.open(path) as t:
            for m in t.getmembers():
                if m.name.endswith('kjmx/jmx.csv'):
                    return t.extractfile(m).read().decode(errors='replace')
        return ''
    opener = gzip.open if path.endswith('.gz') else open
    with opener(path, 'rt', errors='replace') as f:
        return f.read()


def main():
    p = argparse.ArgumentParser()
    p.add_argument('path')
    p.add_argument('--io-threads', type=int, default=16)
    a = p.parse_args()
    s = series(parse_jmx_csv(read_csv(a.path)), a.io_threads)
    if not s:
        sys.exit('no JMX reports found')
    print(f'{"series":46s} {"n":>6s} {"min":>10s} {"median":>10s} {"max":>10s}')
    for name in sorted(s):
        v = sorted(x for _, x in s[name])
        print(f'{name:46s} {len(v):6d} {v[0]:10.3f} {v[len(v) // 2]:10.3f} {v[-1]:10.3f}')


if __name__ == '__main__':
    main()
