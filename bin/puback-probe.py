#!/usr/bin/env python3
"""Publish response time probe: time from PUBLISH until the broker completes it, on a sample of connections.

emqtt-bench does not report publish latency (its publish_latency counter stays at 0), so the benchmark runs this
probe next to the load. Each probe connection publishes once per second (like a benchmark client) and times every
publish until the broker completes it:
  QoS 0  PUBLISH, then PINGREQ -> PINGRESP (the broker has read the PUBLISH; there is no acknowledgement of the PUBLISH itself, so
         "acked" counts the PINGRESPs and whether the messages reached Kafka is checked by the end offsets, see bin/run-scenario.sh)
  QoS 1  PUBLISH -> PUBACK
  QoS 2  PUBLISH -> PUBREC, PUBREL -> PUBCOMP (the whole exchange; the time to PUBREC is reported too)
Each connection has one publish in flight at a time, like emqtt-bench with INFLIGHT=1. No dependencies; MQTT 3.1.1
over plain TCP.

Usage: puback-probe.py <host> <port> <connections> <duration_s> <run_id> [payload_bytes] [qos]
PROBE_LOG=<file> writes one CSV row per publish (see "Per-publish log" below). PROBE_ACK_TIMEOUT_S (default 10) is how long a publish may wait for its acknowledgement before it counts as timed out; the summary also reports
first_ack_ms, the time from the start of the probe to its first completed publish.
Per-publish log (PROBE_LOG): a comment header with the run, qos, connections, the wall clock (epoch ms) and monotonic clock (ms) at the start of the
probe and the offset of its 5 s progress ticker, then rows conn,seq,send_wall_ms,send_mono_ms,phase_ms,lat1_ms,lat2_ms,flag: lat1_ms is the time from the
PUBLISH to PUBACK (QoS 1), PUBREC (QoS 2) or PINGRESP (QoS 0), lat2_ms the time to PUBCOMP (QoS 2), phase_ms the send time modulo 1000 on the monotonic
clock (a connection keeps its phase), flag ok, timeout or disconnected. Each connection starts at its own random offset inside the first second (seeded by
the run id and the connection number), and the progress ticker starts 2.37 s in, so neither the publishes nor the ticks are aligned to each other.
With PROBE_PROGRESS=<file> it also appends one JSON line every 5 s (epoch ms and the running counters), to see the rate over time.
Writes a JSON summary to stdout: qos, sent, acked (completed), timed_out, connect_failed, disconnected,
avg/p50/p90/p99/p999/max in ms, and for QoS 2 the same percentiles up to PUBREC under "pubrec".
"""
import asyncio, json, os, random, struct, sys, time

HOST, PORT, CONNS, DURATION, RUN = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), float(sys.argv[4]), sys.argv[5]
PAYLOAD = b'x' * (int(sys.argv[6]) if len(sys.argv) > 6 else 1024)
QOS = int(sys.argv[7]) if len(sys.argv) > 7 else 1
assert QOS in (0, 1, 2), 'qos must be 0, 1 or 2'
ACK_TIMEOUT = float(os.environ.get('PROBE_ACK_TIMEOUT_S', '10'))   # for the whole exchange
STARTED = time.monotonic()
first_ack_ms = []   # time from the start of the probe to its first completed publish
TICKER_OFFSET_S = 2.37   # the progress ticker's first tick, so it does not coincide with the publish cycle of any connection
STARTED_WALL_MS = int(time.time() * 1000)
LOG = None
PUBACK, PUBREC, PUBCOMP, PINGRESP = 4, 5, 7, 13
samples, pubrec_samples = [], []
stats = {'sent': 0, 'acked': 0, 'timed_out': 0, 'connect_failed': 0, 'disconnected': 0}


def varint(n):
    out = bytearray()
    while True:
        b, n = n % 128, n // 128
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


def utf8(s):
    b = s.encode()
    return struct.pack('>H', len(b)) + b


def packet(first, body):
    return bytes([first]) + varint(len(body)) + body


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


async def expect(reader, ptype, pid, deadline):
    """Read until a packet of type ptype for packet ID pid arrives; anything else (PINGRESP etc.) is skipped."""
    while True:
        first, body = await asyncio.wait_for(read_packet(reader), max(0.0, deadline - time.monotonic()))
        if first >> 4 == ptype and struct.unpack('>H', body[:2])[0] == pid:
            return


async def expect_type(reader, ptype, deadline):
    """Read until a packet of type ptype arrives (QoS 0 has no packet ID to match)."""
    while True:
        first, _ = await asyncio.wait_for(read_packet(reader), max(0.0, deadline - time.monotonic()))
        if first >> 4 == ptype:
            return


def log_row(conn, seq, send_wall_ms, send_mono_s, lat1, lat2, flag):
    """One CSV row of the per-publish log (PROBE_LOG); latencies in ms, empty where the stage was not reached."""
    if LOG is not None:
        mono_ms = (send_mono_s - STARTED) * 1000
        f = lambda v: '' if v is None else f'{v:.3f}'
        LOG.write(f'{conn},{seq},{send_wall_ms:.3f},{mono_ms:.3f},{mono_ms % 1000:.3f},{f(lat1)},{f(lat2)},{flag}\n')


async def client(i, start_at):
    await asyncio.sleep(max(0.0, start_at - time.monotonic()))
    seq = 0
    cid = f'{RUN}-probe-{i}'
    topic = f'device/{RUN}-probe-{i}'
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_connection(HOST, PORT), 10)
        if LOG:
            LOG.write(f'# conn_port {i} {"{}:{}".format(*writer.get_extra_info("sockname")[:2])}\n')   # the local address of the connection, to find its packets in a capture
        connect = utf8('MQTT') + bytes([4, 0x02]) + struct.pack('>H', 300) + utf8(cid)   # clean session, keepalive 300
        writer.write(packet(0x10, connect))
        first, body = await asyncio.wait_for(read_packet(reader), 10)
        if first >> 4 != 2 or body[1] != 0:
            raise RuntimeError(f'CONNACK {body[1] if len(body) > 1 else "?"}')
    except Exception:
        stats['connect_failed'] += 1
        return
    end = time.monotonic() + DURATION
    pid = 0
    try:
        while time.monotonic() < end:
            tick = time.monotonic()
            deadline = tick + ACK_TIMEOUT
            pid = pid % 65535 + 1
            seq += 1
            send_wall = time.time() * 1000
            lat1 = lat2 = None
            flag = 'ok'
            writer.write(packet(0x30 | QOS << 1, utf8(topic) + (struct.pack('>H', pid) if QOS else b'') + PAYLOAD))
            if QOS == 0:
                writer.write(packet(0xC0, b''))   # PINGREQ: its PINGRESP follows the PUBLISH on the connection
            await writer.drain()
            stats['sent'] += 1
            try:
                if QOS == 0:
                    await expect_type(reader, PINGRESP, deadline)
                    lat1 = (time.monotonic() - tick) * 1000
                elif QOS == 1:
                    await expect(reader, PUBACK, pid, deadline)
                    lat1 = (time.monotonic() - tick) * 1000
                else:
                    await expect(reader, PUBREC, pid, deadline)
                    lat1 = (time.monotonic() - tick) * 1000
                    pubrec_samples.append(lat1)
                    writer.write(packet(0x62, struct.pack('>H', pid)))                       # PUBREL
                    await writer.drain()
                    await expect(reader, PUBCOMP, pid, deadline)
                    lat2 = (time.monotonic() - tick) * 1000
                samples.append((time.monotonic() - tick) * 1000)
                stats['acked'] += 1
                if not first_ack_ms:
                    first_ack_ms.append((time.monotonic() - STARTED) * 1000)
            except asyncio.TimeoutError:
                # The exchange is abandoned. A late PUBACK/PUBREC/PUBCOMP for this packet ID is skipped by expect(),
                # since the next publish uses the next packet ID.
                stats['timed_out'] += 1
                flag = 'timeout'
            except (asyncio.IncompleteReadError, ConnectionError):
                log_row(i, seq, send_wall, tick, lat1, lat2, 'disconnected')
                raise
            log_row(i, seq, send_wall, tick, lat1, lat2, flag)
            await asyncio.sleep(max(0.0, 1.0 - (time.monotonic() - tick)))
        writer.write(packet(0xE0, b''))
        await writer.drain()
    except (asyncio.IncompleteReadError, ConnectionError):
        stats['disconnected'] += 1
    finally:
        writer.close()


def pct(sorted_ms, q):
    return round(sorted_ms[min(len(sorted_ms) - 1, int(q * len(sorted_ms)))], 2) if sorted_ms else None


def percentiles(ms):
    s = sorted(ms)
    return dict(avg_ms=round(sum(s) / len(s), 2) if s else None,
                p50_ms=pct(s, .50), p90_ms=pct(s, .90), p99_ms=pct(s, .99), p999_ms=pct(s, .999),
                max_ms=round(s[-1], 2) if s else None)


async def progress(path):
    with open(path, 'a', buffering=1) as f:
        await asyncio.sleep(TICKER_OFFSET_S)
        while True:
            f.write(json.dumps(dict(stats, t_ms=int(time.time() * 1000))) + '\n')
            await asyncio.sleep(5)


async def main():
    global LOG
    t0 = time.monotonic()
    if os.environ.get('PROBE_LOG'):
        LOG = open(os.environ['PROBE_LOG'], 'w', buffering=1)
        LOG.write(f'# probe-log v1 run={RUN} qos={QOS} connections={CONNS} start_wall_ms={STARTED_WALL_MS} start_mono_ms=0 '
                  f'ticker_offset_ms={int(TICKER_OFFSET_S * 1000)} ack_timeout_s={ACK_TIMEOUT}\n')
        LOG.write('conn,seq,send_wall_ms,send_mono_ms,phase_ms,lat1_ms,lat2_ms,flag\n')
    ticker = asyncio.ensure_future(progress(os.environ['PROBE_PROGRESS'])) if os.environ.get('PROBE_PROGRESS') else None
    # each connection starts at its own random offset inside the first second (seeded by the run and the connection number), so the publishes are
    # spread over the second without a grid that lines up with the progress ticker
    await asyncio.gather(*(client(i, t0 + random.Random(f'{RUN}-{i}').random()) for i in range(CONNS)))
    if ticker:
        ticker.cancel()
    if LOG is not None:
        LOG.close()
    out = dict(stats, qos=QOS, connections=CONNS, duration_s=DURATION, ack_timeout_s=ACK_TIMEOUT,
               first_ack_ms=round(first_ack_ms[0], 1) if first_ack_ms else None, **percentiles(samples))
    if QOS == 2:
        out['pubrec'] = percentiles(pubrec_samples)
    print(json.dumps(out))


asyncio.run(main())
