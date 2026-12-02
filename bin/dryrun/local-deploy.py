#!/usr/bin/env python3
"""Local stand-in for deploy/ansible/deploy.yaml, for a dry run of the harness on one machine (see bin/dryrun/dry-run.sh).

Usage: local-deploy.py <deploy/ansible dir> [-e @vars.yml ...] [-e key=value ...]
It renders the real shell commands of deploy.yaml (Kafka, topics, Zilla start, broker.env, zilla.yaml) with the same variables the playbook would use (group_vars/all.yaml,
the arm file, local overrides) and runs them on this machine, so the docker flags, the arm's -P properties, the tmpfs mounts, the crash and GC log options are the ones
a real deploy would use. What it does not do: Ansible itself, package installation, kernel settings, formatting a data volume, pulling images, the sysctl of core_pattern
and stopping apport (the crash directory and the OnError script are created, the kernel setting is skipped).
"""
import os
import re
import subprocess
import sys
import time

import jinja2
import yaml

adir = sys.argv[1]
env = jinja2.Environment(undefined=jinja2.StrictUndefined, keep_trailing_newline=True, trim_blocks=True)
env.filters['bool'] = lambda v: v if isinstance(v, bool) else str(v).lower() in ('true', 'yes', '1')
v = yaml.safe_load(open(os.path.join(adir, 'group_vars', 'all.yaml')))
args = sys.argv[2:]
while args:
    a = args.pop(0)
    if a == '-e':
        e = args.pop(0)
        if e.startswith('@'):
            v.update(yaml.safe_load(open(e[1:])) or {})
        else:
            k, val = e.split('=', 1)
            v[k] = yaml.safe_load(val)
v.update({'private_ip': '127.0.0.1', 'playbook_dir': adir, 'broker': 'zilla'})
v['groups'] = {'kafka': ['kafka-0']}
v['hostvars'] = {'kafka-0': {'private_ip': '127.0.0.1'}}


def render(text, extra=None):
    ctx = dict(v)
    ctx.update(extra or {})
    return env.from_string(text).render(**ctx)


def render_vars(task_vars):
    out = {}
    for k, t in task_vars.items():
        out[k] = ' '.join(render(t, out).split()) if isinstance(t, str) else t
    return out


NOFILE = os.environ.get('DRYRUN_NOFILE', '20000')   # a sandbox may not allow the 1,048,576 of the real deploy


def sh(cmd, check=True):
    cmd = re.sub(r'nofile=\d+:\d+', f'nofile={NOFILE}:{NOFILE}', cmd)
    print('+', cmd.strip().splitlines()[0][:150], flush=True)
    r = subprocess.run(['bash', '-c', cmd], capture_output=True, text=True)
    if check and r.returncode:
        print(r.stdout[-2000:], r.stderr[-2000:], file=sys.stderr)
        sys.exit(f'failed: {cmd[:100]}')
    return r


plays = yaml.safe_load(open(os.path.join(adir, 'deploy.yaml')))
kafka = next(p for p in plays if p['hosts'] == 'kafka')
broker = next(p for p in plays if p['hosts'] == 'broker')
task = lambda play, name, key='tasks': next(t for t in play[key] if t.get('name') == name)
zilla_block = next(t for t in broker['tasks'] if t.get('name') == 'Zilla')['block']
ztask = lambda name: next(t for t in zilla_block if t.get('name') == name)

# Kafka: the real start command, with a small heap and a local data directory
v['kafka_heap'] = v.get('kafka_heap_local', '-Xms1g -Xmx1g')
v['kafka_jmx'] = os.environ.get('DRYRUN_KAFKA_JMX') == '1' or v.get('kafka_jmx', False)
sh(render(task(kafka, 'Start Kafka with an empty log directory')['ansible.builtin.shell']).replace('/data/kafka', '/data/kafka'))
for _ in range(60):
    if sh('docker exec -e JMX_PORT= -e KAFKA_JMX_OPTS= kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list', check=False).returncode == 0:
        break
    time.sleep(2)
cmd = task(kafka, 'Enable share groups')['ansible.builtin.command']
sh(' '.join(render(cmd).split()))
for item in v['kafka_topics']:
    c = task(kafka, 'Create topics')['ansible.builtin.command']
    topics = {k: (render(x) if isinstance(x, str) else x) for k, x in item.items()}
    sh(' '.join(render(c, {'item': topics}).split()))

# broker: pre tasks
for d in ('/etc/zilla', '/opt/mqtt-benchmark'):
    os.makedirs(d, exist_ok=True)
sh('docker rm -f zilla emqx >/dev/null 2>&1 || true', check=False)
rec = task(broker, 'Record the broker under test', 'pre_tasks')['ansible.builtin.copy']['content']
open('/opt/mqtt-benchmark/broker.env', 'w').write(render(rec, {'mqtt_port': v['mqtt_port']}).replace('MQTT_PORT=7183', 'MQTT_PORT=7183'))
tmpl = open(os.path.join(adir, 'templates', 'zilla.yaml.j2')).read()
open('/etc/zilla/zilla.yaml', 'w').write(render(tmpl))
if v.get('zilla_diagnostics') or v.get('zilla_gc_log'):
    os.makedirs('/var/log/zilla', exist_ok=True)
    os.chmod('/var/log/zilla', 0o777)
    open('/var/log/zilla/gc.log', 'w').close()
if v.get('zilla_crash_dir'):
    d = v['zilla_crash_dir']
    os.makedirs(d, exist_ok=True)
    os.chmod(d, 0o777)
    script = ztask('Crash directory and core dumps (zilla_crash_dir)')['ansible.builtin.shell']
    printf = next(l for l in script.splitlines() if l.strip().startswith('printf'))   # the abort script only; apport and core_pattern are left alone
    sh(render(printf.strip()))
# the Zilla container itself
zt = ztask('Start Zilla with an empty engine directory')
rv = render_vars(zt['vars'])
shell = zt['ansible.builtin.shell']
cmd = render(shell, rv)
for k in ('/dev/shm/zilla-engine:rw,mode=1777,size=24g',):   # keep the arm's sizes but local tmpfs sizes are limits, not allocations
    pass
print('zilla command:', ' '.join(cmd.split()), flush=True)
sh(cmd)
for _ in range(60):
    log = sh('docker logs zilla 2>&1', check=False).stdout
    state = sh("docker inspect zilla --format '{{.State.Status}}'", check=False).stdout.strip()
    if 'ENGINE_STARTED' in log:
        break
    if state != 'running':
        sys.exit('zilla is ' + state + '\n' + log[-1500:])
    time.sleep(2)
else:
    sys.exit('zilla did not start')
# the clients' files
os.makedirs('/opt/mqtt-benchmark', exist_ok=True)
for f in ('puback-probe.py', 'qos2-delivery.py'):
    subprocess.run(['cp', os.path.join(adir, '..', '..', 'bin', f), '/opt/mqtt-benchmark/' + f], check=True)
print('deployed', v.get('zilla_image'), flush=True)
