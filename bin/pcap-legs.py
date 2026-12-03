#!/usr/bin/env python3
"""Offline analysis of the capture of a TCPDUMP=1 run (capture/probe.pcap.gz and capture/kafka.pcap.gz; see bin/capture-ring.sh).

Usage: pcap-legs.py --probe probe.pcap.gz --kafka kafka.pcap.gz [--mqtt-port 7183] [--kafka-port 9092] [--gap-ms 100] [--slow-ms 100]
The capture was taken on the Zilla host with -s 96 (headers and about 30 payload bytes), so time stamps are taken at the host's network interface.
Prints, for each file:
  TCP anomalies per flow    retransmitted segments (same sequence range seen again), out-of-order segments (a lower sequence after a higher one that was not
                            seen before), duplicate ACKs (pure ACKs repeating the previous ack number, 3 or more in a row counted separately)
  probe flows (MQTT)        for each PUBLISH (first byte 0x3x) coming in on the MQTT port, the time to the next PUBACK (0x40) or PUBREC (0x50) going out on
                            the same flow: the time the Zilla host took from receiving the publish to sending the acknowledgement, as seen at its interface:
                            percentiles, count above --slow-ms, and the slowest events with their time since the start of the capture
  Kafka flows               for each produce (or any) request the Zilla host sends to Kafka and its response, matched by correlation id: request start to
                            response start and request end (last byte) to response start (the Kafka plus network leg), percentiles, the slowest, and
                            data gaps above --gap-ms on a flow in either direction while the flow was busy
The client side of the probe (the probe's own PUBACK time) is in probe-log.csv.gz: the difference between its latency and the one printed here is the network and
client time. Pure Python, no dependencies.
"""
import argparse
import bisect
import collections
import gzip
import statistics
import struct
import sys


def open_pcap(path):
    return gzip.open(path, 'rb') if path.endswith('.gz') else open(path, 'rb')


def read_packets(path):
    """Yields (ts seconds, src, sport, dst, dport, flags, seq, ack, payload_len, payload_head) of every TCP/IPv4 packet of an Ethernet pcap."""
    with open_pcap(path) as f:
        head = f.read(24)
        magic = struct.unpack('<I', head[:4])[0]
        if magic in (0xA1B2C3D4, 0xA1B23C4D):
            end, nano = '<', magic == 0xA1B23C4D
        else:
            end, nano = '>', struct.unpack('>I', head[:4])[0] == 0xA1B23C4D
        linktype = struct.unpack(end + 'I', head[20:24])[0]
        offset = 14 if linktype == 1 else 0
        while True:
            h = f.read(16)
            if len(h) < 16:
                return
            sec, frac, caplen, _ = struct.unpack(end + 'IIII', h)
            data = f.read(caplen)
            ts = sec + frac / (1e9 if nano else 1e6)
            ip = data[offset:]
            if len(ip) < 20 or ip[0] >> 4 != 4 or ip[9] != 6:
                continue
            ihl = (ip[0] & 15) * 4
            total = struct.unpack('>H', ip[2:4])[0]
            tcp = ip[ihl:]
            if len(tcp) < 20:
                continue
            sport, dport, seq, ack, offs, flags = struct.unpack('>HHIIBB', tcp[:14])
            thl = (offs >> 4) * 4
            payload_len = max(0, total - ihl - thl)
            src, dst = '.'.join(map(str, ip[12:16])), '.'.join(map(str, ip[16:20]))
            yield ts, src, sport, dst, dport, flags, seq, ack, payload_len, bytes(tcp[thl:thl + payload_len])


def pct(values, q):
    s = sorted(values)
    return s[min(len(s) - 1, int(q * len(s)))] if s else None


def summary(values):
    return (f'n {len(values)} p50 {pct(values, .5):.2f} p90 {pct(values, .9):.2f} p99 {pct(values, .99):.2f} max {max(values):.2f} ms'
            if values else 'none')


def flow_key(src, sport, dst, dport, server_port):
    """(client address, client port) and the direction: 'in' toward the server port, 'out' from it."""
    if dport == server_port:
        return (src, sport), 'in'
    return (dst, dport), 'out'


def tcp_anomalies(packets, server_port):
    """{flow: Counter(retrans, ooo, dupack, dupack3)} from data sequence ranges and ACK repeats per direction."""
    seen = collections.defaultdict(set)
    highest = {}
    last_ack = {}
    dups = {}
    out = collections.defaultdict(collections.Counter)
    for ts, src, sport, dst, dport, flags, seq, ack, plen, _ in packets:
        flow, d = flow_key(src, sport, dst, dport, server_port)
        k = (flow, d)
        if plen:
            if (seq, plen) in seen[k]:
                out[flow]['retrans'] += 1
            else:
                if k in highest and seq < highest[k]:
                    out[flow]['ooo'] += 1
                seen[k].add((seq, plen))
                highest[k] = max(highest.get(k, 0), seq + plen)
        elif flags & 0x10 and not flags & 0x07:
            if last_ack.get(k) == ack:
                dups[k] = dups.get(k, 0) + 1
                out[flow]['dupack'] += 1
                if dups[k] == 3:
                    out[flow]['dupack3'] += 1
            else:
                dups[k] = 0
            last_ack[k] = ack
    return out


def mqtt_latencies(packets, mqtt_port):
    """[(t of the PUBLISH in, ack latency in ms, flow)] from PUBLISH (0x3x, in) to the next PUBACK/PUBREC (0x4x/0x5x, out) of the same flow."""
    pending, out = {}, []
    for ts, src, sport, dst, dport, flags, seq, ack, plen, payload in packets:
        if not plen:
            continue
        flow, d = flow_key(src, sport, dst, dport, mqtt_port)
        kind = payload[0] >> 4
        if d == 'in' and kind == 3:
            pending.setdefault(flow, ts)
        elif d == 'out' and kind in (4, 5) and flow in pending:
            t_in = pending.pop(flow)
            out.append((t_in, (ts - t_in) * 1000.0, flow))
    return out


def stream_segments(packets, kafka_port):
    """{(flow, direction): [(ts, seq, payload_len, head)]} of the data segments, in capture order."""
    out = collections.defaultdict(list)
    for ts, src, sport, dst, dport, flags, seq, ack, plen, payload in packets:
        if plen:
            flow, d = flow_key(src, sport, dst, dport, kafka_port)
            out[(flow, d)].append((ts, seq, plen, payload))
    return out


class SegIndex:
    """Sorted index of one stream's data segments for lookups of the time of a byte position (bisect: a flow can carry hundreds of thousands of segments)."""

    def __init__(self, segments):
        rows = sorted((seq, seq + plen, ts) for ts, seq, plen, _ in segments)
        self.starts = [r[0] for r in rows]
        self.rows = rows
        self.last_ts = max((ts for ts, _, _, _ in segments), default=None)

    def time(self, position):
        """Time of the segment covering the byte at `position` (None when it was not captured); looks a few rows back for overlapping retransmissions."""
        i = bisect.bisect_right(self.starts, position) - 1
        for k in range(i, max(-1, i - 8), -1):
            seq, end, ts = self.rows[k]
            if seq <= position < end:
                return ts
        return None


def kafka_exchanges(packets, kafka_port, with_size=False):
    """[(request start t, request end t, response start t, response end t, correlation id, api key, flow)] by correlation id (with_size adds the request size in bytes).

    Requests (toward Kafka) are found by a plausible header at a segment start: length, api key (2), version (2), correlation id (4); the next request on the
    flow starts at start + 4 + length. Responses start with length and correlation id; a response is matched to the pending request with that id and the next
    one starts at start + 4 + length.
    """
    streams = stream_segments(packets, kafka_port)
    out = []
    for (flow, d), segs in streams.items():
        if d != 'in':
            continue
        rsegs = streams.get((flow, 'out'), [])
        sidx, ridx = SegIndex(segs), SegIndex(rsegs)
        requests = {}
        pos = None
        for ts, seq, plen, head in segs:
            if pos is not None and seq > pos:
                pos = None
            if pos is None or not (seq <= pos < seq + plen):
                if len(head) >= 12:
                    length, api, ver, corr = struct.unpack('>IhhI', head[:12])
                    if 8 <= length < 100_000_000 and 0 <= api < 100 and 0 <= ver < 20:
                        pos = seq
                    else:
                        continue
                else:
                    continue
            while pos is not None and seq <= pos < seq + plen:
                offset = pos - seq
                if offset + 12 > len(head):
                    break
                length, api, ver, corr = struct.unpack('>IhhI', head[offset:offset + 12])
                end = pos + 4 + length
                requests[corr] = (sidx.time(pos), sidx.time(end - 1) or sidx.last_ts, api, pos, end)
                pos = end
        rpos = None
        for ts, seq, plen, head in rsegs:
            if rpos is not None and seq > rpos:
                rpos = None
            if rpos is None:
                if len(head) >= 8:
                    length, corr = struct.unpack('>II', head[:8])
                    if corr in requests and 4 <= length < 100_000_000:
                        rpos = seq
            while rpos is not None and seq <= rpos < seq + plen:
                offset = rpos - seq
                if offset + 8 > len(head):
                    break
                length, corr = struct.unpack('>II', head[offset:offset + 8])
                end = rpos + 4 + length
                if corr in requests:
                    rs, re_, api, rq_start, rq_end = requests[corr]
                    row = (rs, re_, ridx.time(rpos), ridx.time(end - 1), corr, api, flow)
                    out.append(row + (rq_end - rq_start,) if with_size else row)
                rpos = end
    return out


def produce_size_phases(exchanges, bin_ms=100):
    """{bin: (requests, bytes, sizes p10 p50 p90 p99 max)} of the Produce requests (api key 0) by the phase of their start within the second.

    `exchanges` come from kafka_exchanges(..., with_size=True); the bin is the start time modulo one second in bin_ms steps.
    """
    sizes = collections.defaultdict(list)
    for rs, _, _, _, _, api, _, size in exchanges:
        if api == 0 and rs is not None:
            sizes[int((rs % 1.0) * 1000 // bin_ms)].append(size)
    return {b: (len(v), sum(v), [pct(v, q) for q in (0.1, 0.5, 0.9, 0.99)] + [max(v)]) for b, v in sorted(sizes.items())}


def data_gaps(packets, port, gap_s):
    """[(gap ms, flow, direction, t)] between consecutive data segments of a flow direction above gap_s while the flow carried more than 20 segments."""
    streams = stream_segments(packets, port)
    out = []
    for (flow, d), segs in streams.items():
        if len(segs) < 20:
            continue
        for (t1, _, _, _), (t2, _, _, _) in zip(segs, segs[1:]):
            if t2 - t1 > gap_s:
                out.append(((t2 - t1) * 1000.0, flow, d, t1))
    return sorted(out, reverse=True)


def report(probe_path, kafka_path, mqtt_port, kafka_port, gap_ms, slow_ms, out=sys.stdout, sizes=False):
    w = lambda s='': print(s, file=out)
    if probe_path:
        pk = list(read_packets(probe_path))
        t0 = pk[0][0] if pk else 0
        w(f'== probe flows ({probe_path}): {len(pk)} packets, {len({flow_key(p[1], p[2], p[3], p[4], mqtt_port)[0] for p in pk})} flows, {pk[-1][0] - t0:.1f} s' if pk else '== probe: no packets')
        an = tcp_anomalies(pk, mqtt_port)
        total = collections.Counter()
        for c in an.values():
            total.update(c)
        w(f'  TCP: retransmitted segments {total["retrans"]}, out-of-order {total["ooo"]}, duplicate ACKs {total["dupack"]} (runs of 3+: {total["dupack3"]}), flows affected {len(an)}')
        lat = mqtt_latencies(pk, mqtt_port)
        v = [l for _, l, _ in lat]
        w(f'  PUBLISH in -> ack out at the Zilla interface: {summary(v)}; above {slow_ms} ms: {sum(x > slow_ms for x in v)}')
        for t, l, flow in sorted(lat, key=lambda x: -x[1])[:5]:
            w(f'    {l:8.2f} ms  flow {flow[0]}:{flow[1]}  +{t - t0:.2f} s')
    if kafka_path:
        kp = list(read_packets(kafka_path))
        t0 = kp[0][0] if kp else 0
        w(f'== Kafka flows ({kafka_path}): {len(kp)} packets, {kp[-1][0] - t0:.1f} s' if kp else '== Kafka: no packets')
        an = tcp_anomalies(kp, kafka_port)
        total = collections.Counter()
        for c in an.values():
            total.update(c)
        w(f'  TCP: retransmitted segments {total["retrans"]}, out-of-order {total["ooo"]}, duplicate ACKs {total["dupack"]} (runs of 3+: {total["dupack3"]}), flows affected {len(an)}')
        ex = kafka_exchanges(kp, kafka_port, with_size=sizes)
        ex = [e for e in ex if None not in e[:4]]
        a = [(e[2] - e[0]) * 1000.0 for e in ex]
        b = [(e[2] - e[1]) * 1000.0 for e in ex]
        w(f'  {len(ex)} request/response pairs matched by correlation id')
        w(f'  request start -> response start: {summary(a)}')
        w(f'  request end   -> response start: {summary(b)}')
        for e in sorted(ex, key=lambda e: -(e[2] - e[1]))[:5]:
            w(f'    {(e[2] - e[1]) * 1000:8.2f} ms (end->start), {(e[3] - e[0]) * 1000:8.2f} ms total, api {e[5]} corr {e[4]} flow {e[6][0]}:{e[6][1]} +{e[0] - t0:.2f} s')
        if sizes:
            w('  Produce requests by the phase of their start within the second (100 ms bins): requests, MB, request size p10/p50/p90/p99/max in KB')
            for b, (n, total, q) in produce_size_phases(ex).items():
                w(f'    {b * 100:4d} ms {n:8d} {total / 1e6:9.1f}   ' + ' / '.join(f'{x / 1000:.1f}' for x in q))
        gaps = data_gaps(kp, kafka_port, gap_ms / 1000.0)
        w(f'  data gaps above {gap_ms} ms on busy flows: {len(gaps)}' + ('; largest ' + ', '.join(f'{g:.0f} ms ({d})' for g, _, d, _ in gaps[:5]) if gaps else ''))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--probe')
    p.add_argument('--kafka')
    p.add_argument('--mqtt-port', type=int, default=7183)
    p.add_argument('--kafka-port', type=int, default=9092)
    p.add_argument('--gap-ms', type=float, default=100.0)
    p.add_argument('--slow-ms', type=float, default=100.0)
    p.add_argument('--sizes', action='store_true', help='also print the Produce request count, bytes and size percentiles per 100 ms phase of the second')
    a = p.parse_args()
    if not (a.probe or a.kafka):
        p.error('give --probe and/or --kafka')
    report(a.probe, a.kafka, a.mqtt_port, a.kafka_port, a.gap_ms, a.slow_ms, sizes=a.sizes)


if __name__ == '__main__':
    main()
