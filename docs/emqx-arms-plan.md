# EMQX arms next to Zilla: what exists, what is added, the plan

Plan and harness only. Nothing here has been run on AWS, and nothing was launched or approved.

## What the repo already has for EMQX

- **Version:** `emqx/emqx:6.3.3` pinned by digest (`deploy/ansible/group_vars/all.yaml`, `emqx_image`), single node, the free Community License the image
  starts with (the container reports "EMQX Enterprise 6.3.3"). The README already says 6.3.3 ("What to state with published results") and the repo supports
  it: `ansible-playbook deploy.yaml -e broker=emqx` deploys it, `bin/run-scenario.sh` reads `BROKER=emqx` and port 1883 from `broker.env`, collects the
  action's own counters (`metrics/emqx-action-t0|t1.json`, `emqx_kafka_action` in `summary.json`) and the EMQX log lines at error level.
- **Config:** `deploy/ansible/templates/emqx.hocon.j2` replaces `base.hocon`: a Kafka connector to the Kafka host, an action `kafka_producer:devices` and one
  rule `SELECT * FROM "device/#"`. Set explicitly: topic `mqtt-devices`, key `${topic}`, value `${payload}`, `partition_strategy = key_dispatch`. Everything
  else is the EMQX default, which was read back from a running 6.3.3: `query_mode` async, `required_acks` all_isr, `max_inflight` 10, memory buffer
  (`per_partition_limit` 256 MB, `segment_bytes` 10 MB), `max_batch_bytes` 896 KB, `max_linger_time` 0 ms, no compression, `max_retries` infinity,
  `sync_query_timeout` 5 s (only used by sync), `partitions_limit` all, timestamp `${.timestamp}` (the MQTT message time, written as the record's CreateTime).
- **Scenarios:** all of them run against EMQX (`basic-*`, `mqtt-kafka-*`). `mqtt-kafka-100k` is the 100,000-publisher EMQX-to-Kafka scenario the first commit
  (6e9f385) took from EMQ's published test; the Basic Set scenarios come from the Open MQTT Benchmark Suite.
- **Where "the table's EMQX numbers" came from:** the repo holds no EMQX results (`results/` has only Zilla smoke runs). The README says only that EMQX runs
  through the same harness. The one EMQX figure on record in the session notes, "EMQX 6.3.3 did 100,145 msg/s on the same hardware", came from an earlier
  run of `mqtt-kafka-100k` with `-e broker=emqx` on this same fleet and config (the async control arm below); it is not in the repo, so it is not a
  published result and must be re-measured if it is to be cited.

## What was added on this branch (local only, nothing run on AWS)

- `emqx.hocon.j2`: `emqx_query_mode` (async default, or sync), `emqx_sync_query_timeout`, `emqx_durable_sessions`.
- `group_vars/all.yaml`: `kafka_log_append_time` (default false) adds `message.timestamp.type=LogAppendTime` to `mqtt-devices`.
- Arm files `deploy/ansible/arms/emqx-async.yml`, `emqx-sync.yml` (timeout 30 s), `emqx-durable.yml`; scenario `basic-p2p-1k-short-durable.env`.
- Checked on a local EMQX 6.3.3 container: the sync option is `parameters.query_mode` (under `resource_opts` 6.3.3 rejects it at boot: "unknown query_mode");
  all three arms render and pass the schema check; with a sync action and Kafka paused the PUBACK took 5,002 ms (the 5 s timeout) against 4.7 ms p50 with
  Kafka up, and with an async action 1.0 ms with Kafka up and 0.95 ms with Kafka paused. So sync is the semantics "PUBACK after Kafka", async is not.
  The local check had Kafka and EMQX on one machine; it proves the behaviour, not any rate.

## The arms

| Arm | EMQX setting | Why |
|---|---|---|
| (a) `emqx-async` | README config: async action, memory buffer | control, what the README documents; its PUBACK does not wait for Kafka |
| (b) `emqx-sync` | `query_mode = sync`, `sync_query_timeout` 30 s | the PUBACK waits for Kafka's acknowledgement, the closest match to Zilla's PUBACK-after-Kafka-ack. Open points: the default 5 s timeout would fail publishes at 100K, so it is raised; the number of timed-out or failed requests is `failed` in `emqx_kafka_action`; whether EMQX still delivers the message after a timed-out sync call is not known and must be read from `matched/success/failed/dropped` |
| (c) `emqx-durable` | async action plus `durable_sessions.enable = true`, persistent sessions in the scenario | optional. Durable sessions only act on persistent sessions (clean start off, expiry on), and EMQX persists messages only for durable subscriptions: in the publish-only 100K scenario there are no subscribers, so (c) there costs only session persistence; it is meaningful in the point-to-point scenario. Boots with the option in 6.3.3; its cost is not known |

## One metric that is the same for both brokers

1. **Time until the message is in Kafka:** create `mqtt-devices` with `message.timestamp.type=LogAppendTime` (`kafka_log_append_time: true`, set in all
   arms including the Zilla ones used for the comparison). Kafka then stamps each record with the leader's append time, whoever produced it. The probe puts
   its send wall-clock time (ms) in the first bytes of the payload; a reader on the Kafka host (`kafka-console-consumer --property print.timestamp=true
   print.key=true`, filtered to the probe's topic prefix) computes `LogAppendTime - send_ms` per probe publish. Not built yet: the payload stamp in
   `puback-probe.py` and the reader (about 80 lines plus tests); the topic config is built.
2. **Client-side PUBACK latency** as already recorded (`probe-log.csv.gz`, per publish). For EMQX async it is not a Kafka-inclusive time, so it is reported
   next to metric 1, never instead of it.
3. **Per-run CPU:** the existing recorder (host CPU, per process; the EMQX process is the Erlang VM `beam.smp`, so `record-host.py --match` takes
   `beam.smp` for EMQX, where it takes `ZillaMain` for Zilla; one option to add), and the same fine recorders.
4. **Clock method:** the harness measures offsets by ssh round trip; here the rtt is about 180 ms and the offsets come out at about 85-90 ms, which is
   just rtt/2, so they say nothing at the 1 ms level. `clock-offsets.txt` also records `chronyc tracking` "System time" per host (all within 0.003 ms of
   NTP time in the runs of this suite, with the Amazon Time Sync Service): the common metric uses chrony and treats the hosts as one clock to within the
   chrony error (sub-millisecond; verify with `chronyc tracking` "Last offset" and "RMS offset" at the start and end of each run, which the recorder should
   store). `probe-tails.py` now ignores an ssh offset smaller than its own uncertainty.

## Run list and cost

Same fleet, same Kafka, one table-driver call, `STOP_ON_FAILURE=1`, a clean redeploy per run (the Zilla/EMQX switch is a redeploy).

| Block | Runs | Time |
|---|---|---|
| setup (fleet, bundle, image pull) | 1 | 15 min |
| 100K QoS 1, `mqtt-kafka-100k-endprobe-win-f`: async, sync in order A S S A | 4 | 4 x 19 min = 76 min |
| `basic-p2p-1k-short`: async, sync, durable, in order A S D D S A | 6 | 6 x 9 min = 54 min |
| total | 10 | about 145 min = 2.4 h |

At the unverified list price of about $3.8/h for the fleet that is about $9, a 3 h guard (about $11.5) bounds it. Optional extras: 100K QoS 2 async/sync
(2 x 19 min, about +$2.5), 100K durable (2 x 19 min, about +$2.5, with 100,000 persistent sessions: a stress case, not a like-for-like run).
Zilla runs for the common metric reuse the existing Zilla arms with `kafka_log_append_time: true` (two more runs of each scenario, about +1.2 h, +$4.5).

## What the user would need to approve

Spend up to the figure above, one AWS login, and the unattended single table-driver call; the arm that blocks the PUBACK on Kafka (sync) at 100K may fail
or stall, which `STOP_ON_FAILURE=1` turns into a stopped list that I would report rather than retry.
