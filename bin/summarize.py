#!/usr/bin/env python3
"""Builds results/<run-id>/summary.json from what bin/run-scenario.sh collected.

Inputs in the run directory: run-values.json, metrics/{pub,sub}-<host>-{t0,t1}.txt (emqtt-bench Prometheus pages
at the start and end of the measurement window), puback-probe.json (optional). The scenario file gives the targets.
Usage: summarize.py <run dir> <scenario .env>
"""
import glob, json, os, re, sys, tarfile

run_dir, scenario_file = sys.argv[1], sys.argv[2]
values = json.load(open(os.path.join(run_dir, 'run-values.json')))

scenario = {}


def read_scenario(path):
    """KEY=VALUE lines of a scenario file, following `source <file>` (paths relative to the repo root)"""
    for line in open(path):
        src = re.match(r"\s*(?:source|\.)\s+(\S+)", line)
        if src:
            read_scenario(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', src.group(1)))
            continue
        m = re.match(r"\s*([A-Z_][A-Z0-9_]*)=('([^']*)'|\"([^\"]*)\"|([^#\s]*))", line)
        if m:
            scenario[m.group(1)] = next(g for g in m.groups()[2:] if g is not None)


read_scenario(scenario_file)
num = lambda k, d=0: float(scenario.get(k, d) or d)


def parse(path):
    """Prometheus text page -> {metric name with labels: value}"""
    out = {}
    if not os.path.exists(path):
        return out
    for line in open(path):
        if line.startswith('#') or not line.strip():
            continue
        name, _, val = line.rstrip().rpartition(' ')
        # exact integers where possible: emqtt-bench's e2e_latency_sum can sit near -1.4e20, where a float can't
        # represent the few-thousand-ms difference between two snapshots
        try:
            out[name] = int(val)
        except ValueError:
            try:
                out[name] = float(val)
            except ValueError:
                pass
    return out


def totals(role, label):
    """Sum the pages of every client host for one role and snapshot."""
    acc = {}
    for path in glob.glob(os.path.join(run_dir, 'metrics', f'{role}-*-{label}.txt')):
        for k, v in parse(path).items():
            acc[k] = acc.get(k, 0) + v
    return acc


def delta(role, name):
    return totals(role, 't1').get(name, 0) - totals(role, 't0').get(name, 0)


def read_ms(path):
    """Epoch ms on the client host at which a metrics page was read ('# read_ms' last line), or None for older runs."""
    found = None
    if os.path.exists(path):
        for line in open(path):
            if line.startswith('# read_ms '):
                found = int(line.split()[2])
    return found


def host_rate(role, name, first='t0', last='t1'):
    """Counter rate per second: for every client host, the counter delta over the interval between that host's own two reads,
    summed over the hosts. None when a page has no read time (a run from before the timestamps)."""
    total = 0.0
    pages = 0
    for t1_path in glob.glob(os.path.join(run_dir, 'metrics', f'{role}-*-{last}.txt')):
        t0_path = t1_path[:-len(f'{last}.txt')] + f'{first}.txt'
        a, b = read_ms(t0_path), read_ms(t1_path)
        if a is None or b is None or b <= a:
            return None
        total += (parse(t1_path).get(name, 0) - parse(t0_path).get(name, 0)) * 1000.0 / (b - a)
        pages += 1
    return total if pages else None


def slope_per_s(points):
    """Least-squares slope of (t_ms, value) points, per second; None with fewer than 3 points."""
    if len(points) < 3:
        return None
    mt = sum(t for t, _ in points) / len(points)
    mv = sum(v for _, v in points) / len(points)
    den = sum((t - mt) ** 2 for t, _ in points)
    return sum((t - mt) * (v - mv) for t, v in points) * 1000.0 / den if den else None


def offsets_points(topic, t0_ms, t1_ms, partitions=None):
    """(midpoint ms, summed end offset of every partition) per pass of the recorder's offsets series (recorder-kafka.tgz,
    offsets/offsets.tsv: start_ms end_ms topic partition offset), for the passes inside [t0_ms, t1_ms] that saw every partition."""
    path = os.path.join(run_dir, 'recorder-kafka.tgz')
    if not os.path.exists(path):
        return []
    passes = {}
    with tarfile.open(path) as tar:
        for m in tar.getmembers():
            if m.name.endswith('offsets/offsets.tsv'):
                for line in tar.extractfile(m).read().decode().splitlines():
                    p = line.split('\t')
                    if len(p) == 5 and p[2] == topic:
                        passes.setdefault((int(p[0]), int(p[1])), {})[p[3]] = int(p[4])
    width = partitions or max((len(v) for v in passes.values()), default=0)
    return [((a + b) / 2, sum(v.values())) for (a, b), v in sorted(passes.items())
            if len(v) == width and t0_ms <= (a + b) / 2 <= t1_ms]


def histogram(role, base, use_delta=True):
    """avg and bucket upper bounds for p50/p90/p99 of an emqtt-bench histogram (ms)."""
    t1, t0 = totals(role, 't1'), (totals(role, 't0') if use_delta else {})
    get = lambda k: t1.get(k, 0) - t0.get(k, 0)
    count, total = get(f'{base}_count'), get(f'{base}_sum')
    buckets = sorted(((float('inf') if le == '+Inf' else float(le), get(k))
                      for k in t1 for le in re.findall(rf'^{base}_bucket{{le="([^"]+)"}}$', k)))
    if not count:
        return None

    def pct(q):
        for le, c in buckets:
            if c >= q * count:
                return None if le == float('inf') else le
    return {'count': int(count), 'avg_ms': round(total / count, 2),
            'p50_le_ms': pct(.5), 'p90_le_ms': pct(.9), 'p99_le_ms': pct(.99)}


def n(v):
    return None if v in (None, '', 'null') else round(float(v), 2)


ev = {}
if os.path.exists(os.path.join(run_dir, 'events.txt')):
    for line in open(os.path.join(run_dir, 'events.txt')):
        p = line.split()
        if len(p) == 2:
            ev[p[1]] = int(p[0])
window = values['window_s']
summary = {'run_id': values['run_id'], 'scenario': scenario.get('NAME'), 'mode': values['mode'], 'window_s': window}
summary['broker'] = values['broker']
host = {'broker_cpu_pct_avg': n(values['broker_cpu']), 'broker_mem_used_gib_avg': n(values['broker_mem']),
        'kafka_cpu_pct_avg': n(values['kafka_cpu']), 'broker_tcp_connections_at_end': n(values['broker_tcp_connections']),
        'broker_state_at_end': values.get('broker_state'), 'broker_restarts': values['broker_restarts'],
        # Zilla: AgentTerminationException lines; EMQX: log lines at error level or above
        'broker_errors_logged': values['broker_errors']}

if values['mode'] == 'conn':
    target = int(num('CONNECTIONS'))
    t1 = totals('pub', 't1')
    summary['connections'] = {
        'target': target, 'conn_rate_target': num('CONN_RATE'),
        'connected': int(t1.get('connect_succ', 0)), 'connect_fail': int(t1.get('connect_fail', 0)),
        'success_pct': round(100 * t1.get('connect_succ', 0) / target, 3) if target else None,
        'seconds_to_connect_all': values.get('connect_s'),
        'connect_rate_achieved': round(t1.get('connect_succ', 0) / values['connect_s'], 1) if values.get('connect_s') else None,
        'held_at_end_broker': n(values['broker_tcp_connections']),
        # emqtt-bench's own histograms, under their own names. Neither is a clean CONNECT -> CONNACK time:
        # handshake_duration read 0.07 ms on AWS (below a network round trip), and connect_duration includes
        # emqtt-bench's pacing at the connect rate.
        'emqtt_bench_handshake_duration': histogram('pub', 'mqtt_client_handshake_duration', use_delta=False),
        'emqtt_bench_connect_duration': histogram('pub', 'mqtt_client_connect_duration', use_delta=False),
    }
else:
    try:
        probe = json.load(open(os.path.join(run_dir, 'puback-probe.json')))
    except Exception:
        probe = {}
    probe_msgs = probe.get('acked', 0) or 0
    PCT = ('avg_ms', 'p50_ms', 'p90_ms', 'p99_ms', 'p999_ms', 'max_ms')
    kafka_records = values['k1'] - values['k0'] - probe_msgs
    deliveries = num('DELIVERIES_PER_MSG', 1)
    recv = delta('sub', 'recv')
    sent = delta('pub', 'pub')
    # rates from the real read times: each client host's counter delta over its own interval; Kafka from the slope of the
    # offset series minus the probe's own messages. The coarse values divide by the whole-second window and are kept beside them.
    sent_rate = host_rate('pub', 'pub') or sent / window
    recv_rate = host_rate('sub', 'recv') or recv / window
    kafka_slope = slope_per_s(offsets_points(scenario.get('KAFKA_TOPIC', 'mqtt-devices'), ev.get('t0', 0), ev.get('t1', 0))) \
        if 't0' in ev and 't1' in ev else None
    kafka_rate = kafka_slope - probe_msgs / window if kafka_slope is not None else kafka_records / window
    summary.update({
        'target': {'publishers': int(num('PUBLISHERS')), 'subscribers': int(num('SUBSCRIBERS')), 'qos': int(num('QOS')),
                   'sub_qos': int(num('SUB_QOS', 1)), 'payload_bytes': int(num('PAYLOAD_BYTES')),
                   'pub_msg_rate': round(num('PUBLISHERS') * 1000 / num('PUBLISH_INTERVAL_MS', 1000)),
                   'sub_msg_rate': round(num('PUBLISHERS') * 1000 / num('PUBLISH_INTERVAL_MS', 1000) * deliveries)
                   if num('SUBSCRIBERS') else 0},
        'connections': {'publishers_connected': values['connected'], 'subscribers_subscribed': values['subscribed'],
                        'pub_connect_fail': int(totals('pub', 't1').get('connect_fail', 0)),
                        'sub_connect_fail': int(totals('sub', 't1').get('connect_fail', 0)),
                        'sub_fail': int(totals('sub', 't1').get('sub_fail', 0))},
        'sent_msg_rate': round(sent_rate, 1),
        'sent_msg_rate_coarse': round(delta('pub', 'pub') / window, 1),
        'send_failures': int(delta('pub', 'pub_fail')),
        'kafka_msg_rate': round(kafka_rate, 1),
        'kafka_msg_rate_coarse': round(kafka_records / window, 1),
        'received_msg_rate': round(recv_rate, 1),
        # received vs what the publishers sent in the same window, times subscribers per message (1,000 for fan-out)
        'delivery_pct': round(100 * recv / (sent * deliveries), 2) if sent and num('SUBSCRIBERS') else None,
        'e2e_latency': histogram('sub', 'e2e_latency'),
        # QoS 1: PUBLISH -> PUBACK. QoS 2: PUBLISH -> PUBCOMP (the whole exchange), and PUBLISH -> PUBREC separately.
        'publish_response_ms': {k: probe.get(k) for k in PCT} if probe else None,
        'publish_to_pubrec_ms': {k: probe['pubrec'].get(k) for k in PCT} if probe.get('pubrec') else None,
        'probe': {k: probe.get(k, 1 if k == 'qos' else None)
                  for k in ('qos', 'connections', 'sent', 'acked', 'timed_out', 'connect_failed', 'disconnected')}
        if probe else None,
    })


broker_log_path = os.path.join(run_dir, f"{values['broker']}.log")
if os.path.exists(broker_log_path):
    # what the broker log says, for every scenario: exception lines, error events, engine worker deaths, and whether the cache_server bootstrap block was on
    broker_lines = open(broker_log_path, errors='replace').read().splitlines()
    yaml_path = os.path.join(run_dir, 'zilla.yaml')
    summary['broker_log'] = {
        'exception_lines': sum(1 for l in broker_lines if 'Exception' in l),
        'error_event_lines': sum(1 for l in broker_lines if re.search(r'_ERROR\b|_FAILED\b|_REJECTED\b', l)),
        'worker_deaths': sum(1 for l in broker_lines if 'AgentTerminationException' in l),
        'cache_bootstrap': ('bootstrap:' in open(yaml_path).read()) if os.path.exists(yaml_path) else None,
    }

# which arm ran and the properties of the live Zilla process (from the run's versions.txt: the java command line, -P options after the main class)
versions_path = os.path.join(run_dir, 'versions.txt')
if os.path.exists(versions_path):
    cmdline = next((l.split('=', 1)[1] for l in open(versions_path).read().splitlines() if l.startswith('broker_cmdline=')), '')
    props = dict(m.groups() for m in re.finditer(r'-P(\S+?)=(\S*)', cmdline))
    summary['arm'] = values.get('arm') or None
    summary['broker_properties'] = props
    # effective value of the wakeup property: the one on the live command line; absent means the tip's default (false on 26242e21bd)
    summary['worker_wakeup'] = props.get('zilla.engine.worker.wakeup', 'not set (default)')

idle_path = os.path.join(run_dir, 'idle.json')
if values['mode'] != 'conn' and os.path.exists(idle_path):
    # the pause/probe/resume phase (IDLE_GAP_S): what the probe sent against the Kafka records it added while no load ran, and the
    # rate of the resumed load measured the same way as the window
    idle = json.load(open(idle_path))
    probe_idle = idle.get('probe') or {}
    added = idle['kafka_end_offsets_after_probe'] - idle['kafka_end_offsets_before_probe']
    resumed_slope = slope_per_s(offsets_points(scenario.get('KAFKA_TOPIC', 'mqtt-devices'), ev.get('resume_t0', 0), ev.get('resume_t1', 0))) \
        if 'resume_t0' in ev and 'resume_t1' in ev else None
    summary['idle_phase'] = {
        'mode': idle['mode'], 'gap_s': idle['gap_s'],
        'probe': {k: probe_idle.get(k) for k in ('qos', 'connections', 'sent', 'acked', 'timed_out', 'connect_failed', 'disconnected',
                                                 'first_ack_ms', 'ack_timeout_s', 'p50_ms', 'p99_ms', 'max_ms')},
        'probe_kafka_records_added': added,
        'probe_all_in_kafka': bool(probe_idle) and added == probe_idle.get('sent'),
        'resumed_sent_msg_rate': round(host_rate('pub', 'pub', 'r0', 'r1') or 0, 1),
        'resumed_kafka_msg_rate': round(resumed_slope, 1) if resumed_slope is not None else None,
    }

end_path = os.path.join(run_dir, 'puback-probe-end.json')
if values['mode'] != 'conn' and os.path.exists(end_path):
    # the end-of-run stall probe: fresh connections after the load stopped, every publish acknowledged within the ack timeout
    try:
        end_probe = json.load(open(end_path))
    except Exception:
        end_probe = {}
    log_path = os.path.join(run_dir, f"{values['broker']}.log")
    lines = open(log_path, errors='replace').read().splitlines() if os.path.exists(log_path) else []
    summary['end_probe'] = {
        'qos': end_probe.get('qos'), 'connections': end_probe.get('connections'), 'sent': end_probe.get('sent'),
        'acked': end_probe.get('acked'), 'timed_out': end_probe.get('timed_out'), 'connect_failed': end_probe.get('connect_failed'),
        'disconnected': end_probe.get('disconnected'), 'ack_timeout_s': end_probe.get('ack_timeout_s'),
        'first_ack_ms': end_probe.get('first_ack_ms'), 'p50_ms': end_probe.get('p50_ms'), 'p99_ms': end_probe.get('p99_ms'),
        'max_ms': end_probe.get('max_ms'),
        'passed': bool(end_probe) and end_probe.get('sent', 0) > 0 and end_probe.get('acked') == end_probe.get('sent')
                  and not end_probe.get('timed_out') and not end_probe.get('connect_failed') and not end_probe.get('disconnected'),
        'broker_log_exception_lines': sum(1 for l in lines if 'Exception' in l),
        'broker_log_error_event_lines': sum(1 for l in lines if re.search(r'_ERROR\b|_FAILED\b|_REJECTED\b', l)),
        'worker_deaths': sum(1 for l in lines if 'AgentTerminationException' in l and not l.startswith('\t')),
    }


def emqx_action(label):
    try:
        return json.load(open(os.path.join(run_dir, 'metrics', f'emqx-action-{label}.json')))['metrics']
    except Exception:
        return None


# EMQX only: its Kafka action's own counters over the window, to compare with the Kafka offsets
a0, a1 = emqx_action('t0'), emqx_action('t1')
if a0 and a1:
    summary['emqx_kafka_action'] = {
        **{f'{k}_rate': round((a1.get(k, 0) - a0.get(k, 0)) / window, 1) for k in ('matched', 'success', 'failed', 'dropped')},
        'queuing_at_end': a1.get('queuing'), 'inflight_at_end': a1.get('inflight'),
        'dropped_total': a1.get('dropped'), 'failed_total': a1.get('failed')}

summary['hosts'] = host
print(json.dumps(summary, indent=2))
