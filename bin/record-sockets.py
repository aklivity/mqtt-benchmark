#!/usr/bin/env python3
"""Socket counters and queue depths on the Zilla host, cheaply, for the fine recorder (FINE_REC=1 in bin/run-scenario.sh).

Usage: record-sockets.py <outdir> --port 7183 [--interval 1] [--queue-every 5]   (stops when <outdir>/stop exists)
Every --interval seconds, sockets.tsv gets one row: epoch ms, then name=value pairs read from /proc/net/snmp (Tcp: RetransSegs, InErrs,
OutRsts, CurrEstab, ActiveOpens, PassiveOpens, AttemptFails, EstabResets), /proc/net/netstat (TcpExt: ListenOverflows, ListenDrops,
TCPBacklogDrop, TCPTimeouts, TCPLossProbes, TCPSpuriousRTOs, TCPRcvQDrop, TCPOFOQueue) and /proc/net/sockstat (sockets used, TCP inuse, orphan,
tw, alloc, mem pages). Every --queue-every seconds, sockq.tsv gets one row for the established sockets whose local port is --port, parsed from
/proc/net/tcp and /proc/net/tcp6: epoch ms, sockets, sum and maximum of rx_queue, sockets with a non-empty rx_queue, the same for tx_queue.
The queue scan reads every socket of the host once (about 100,000 lines at 100K connections), which is why it is not per second.
"""
import argparse
import os
import time

SNMP_KEYS = ('RetransSegs', 'InErrs', 'OutRsts', 'CurrEstab', 'ActiveOpens', 'PassiveOpens', 'AttemptFails', 'EstabResets')
NETSTAT_KEYS = ('ListenOverflows', 'ListenDrops', 'TCPBacklogDrop', 'TCPTimeouts', 'TCPLossProbes', 'TCPSpuriousRTOs', 'TCPRcvQDrop', 'TCPOFOQueue')


def pairs(path, prefix, keys):
    """name=value of the wanted keys from a /proc/net file of 'Prefix: names' / 'Prefix: values' line pairs."""
    try:
        lines = [l.split() for l in open(path) if l.startswith(prefix + ':')]
    except OSError:
        return {}
    out = {}
    for names, values in zip(lines[0::2], lines[1::2]):
        for k, v in zip(names[1:], values[1:]):
            if k in keys:
                out[k] = v
    return out


def sockstat():
    out = {}
    try:
        for line in open('/proc/net/sockstat'):
            p = line.split()
            if p[0] == 'sockets:':
                out['sockets_used'] = p[2]
            elif p[0] == 'TCP:':
                kv = dict(zip(p[1::2], p[2::2]))
                for k in ('inuse', 'orphan', 'tw', 'alloc', 'mem'):
                    out['tcp_' + k] = kv.get(k, '')
    except OSError:
        pass
    return out


def queue_stats(lines, port):
    """(sockets, sum rx, max rx, rx non-empty, sum tx, max tx, tx non-empty) of the established sockets with local port `port` in the lines of /proc/net/tcp[6]."""
    hexport = ':%04X' % port
    n = srx = mrx = nrx = stx = mtx = ntx = 0
    for line in lines:
        p = line.split()
        if len(p) > 4 and p[3] == '01' and p[1].endswith(hexport):
            tx, rx = p[4].split(':')
            tx, rx = int(tx, 16), int(rx, 16)
            n += 1
            srx += rx
            mrx = max(mrx, rx)
            nrx += rx > 0
            stx += tx
            mtx = max(mtx, tx)
            ntx += tx > 0
    return n, srx, mrx, nrx, stx, mtx, ntx


def scan_queues(port):
    lines = []
    for path in ('/proc/net/tcp', '/proc/net/tcp6'):
        try:
            with open(path) as f:
                next(f, None)
                lines.extend(f)
        except OSError:
            pass
    return queue_stats(lines, port)


def main():
    a = argparse.ArgumentParser()
    a.add_argument('outdir')
    a.add_argument('--port', type=int, default=7183)
    a.add_argument('--interval', type=float, default=1.0)
    a.add_argument('--queue-every', type=float, default=5.0)
    a = a.parse_args()
    os.makedirs(a.outdir, exist_ok=True)
    stop = os.path.join(a.outdir, 'stop')
    last_queue = 0.0
    with open(os.path.join(a.outdir, 'sockets.tsv'), 'a', buffering=1) as sock, open(os.path.join(a.outdir, 'sockq.tsv'), 'a', buffering=1) as sq:
        while not os.path.exists(stop):
            started = time.time()
            kv = {}
            kv.update(pairs('/proc/net/snmp', 'Tcp', SNMP_KEYS))
            kv.update(pairs('/proc/net/netstat', 'TcpExt', NETSTAT_KEYS))
            kv.update(sockstat())
            sock.write(f'{int(started * 1000)}\t' + '\t'.join(f'{k}={v}' for k, v in kv.items()) + '\n')
            if started - last_queue >= a.queue_every:
                last_queue = started
                sq.write(f'{int(started * 1000)}\t' + '\t'.join(str(v) for v in scan_queues(a.port)) + '\n')
            time.sleep(max(0.0, a.interval - (time.time() - started)))
    open(os.path.join(a.outdir, 'done'), 'w').write(f'{int(time.time() * 1000)}\n')


if __name__ == '__main__':
    main()
