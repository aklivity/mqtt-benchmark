#!/usr/bin/env python3
"""Per-second size of the active log segment of every partition of a topic, on the Kafka host, without touching the broker.

Usage: record-kafka-sizes.py <outdir> --data /data/kafka --topic mqtt-devices [--interval 1]   (stops when <outdir>/stop exists)
kafka-sizes.tsv: epoch ms, partition, base offset of the active segment (from its file name), size in bytes. The growth of the sizes over time is
the byte rate into Kafka; dividing by the bytes per record (calibrate with the end offsets bin/record-offsets.sh reads every 10 s) gives a message
rate per second. When a segment rolls, the base offset changes and the size restarts, which the analysis handles.
"""
import argparse
import os
import re
import time

SEGMENT = re.compile(r'^(\d{20})\.log$')


def active_segment(partition_dir):
    """(base offset, size) of the .log file with the highest base offset in the directory, or None."""
    best = None
    try:
        for name in os.listdir(partition_dir):
            m = SEGMENT.match(name)
            if m and (best is None or int(m.group(1)) > best[0]):
                best = (int(m.group(1)), name)
        if best:
            return best[0], os.stat(os.path.join(partition_dir, best[1])).st_size
    except OSError:
        pass
    return None


def partitions(data, topic):
    found = {}
    try:
        for name in os.listdir(data):
            m = re.match(r'^' + re.escape(topic) + r'-(\d+)$', name)
            if m:
                found[int(m.group(1))] = os.path.join(data, name)
    except OSError:
        pass
    return found


def main():
    a = argparse.ArgumentParser()
    a.add_argument('outdir')
    a.add_argument('--data', default='/data/kafka')
    a.add_argument('--topic', default='mqtt-devices')
    a.add_argument('--interval', type=float, default=1.0)
    a = a.parse_args()
    os.makedirs(a.outdir, exist_ok=True)
    stop = os.path.join(a.outdir, 'stop')
    dirs = {}
    with open(os.path.join(a.outdir, 'kafka-sizes.tsv'), 'a', buffering=1) as f:
        while not os.path.exists(stop):
            started = time.time()
            if len(dirs) < 1:
                dirs = partitions(a.data, a.topic)
            ms = int(started * 1000)
            for p, d in sorted(dirs.items()):
                seg = active_segment(d)
                if seg:
                    f.write(f'{ms}\t{p}\t{seg[0]}\t{seg[1]}\n')
            time.sleep(max(0.0, a.interval - (time.time() - started)))
    open(os.path.join(a.outdir, 'done'), 'w').write(f'{int(time.time() * 1000)}\n')


if __name__ == '__main__':
    main()
