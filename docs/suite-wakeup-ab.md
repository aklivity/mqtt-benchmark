# Wakeup off versus on (`zilla.engine.worker.wakeup`), 16 runs

Same image (`zilla-bisect:pr3606-26242e2`, built from 26242e21bdaf1195b04541474b0c2ba233eb7f78), same flags (session state store on, GC log on in both
arms); the arms differ only in `-Pzilla.engine.worker.wakeup=false` (A, `pr3606-wakeup-off*`) or `=true` (B, `pr3606-wakeup-on*`). Each run is a clean
redeploy. Fanout is not part of the list.

| Scenario | Runs per arm | Order (A = off, B = on) | Arm files |
|---|---|---|---|
| `mqtt-kafka-100k-endprobe-win-f` (QoS 1, 720 s + end probe) | 3 | A B B A A B | `pr3606-wakeup-off` / `pr3606-wakeup-on` |
| `mqtt-kafka-100k-q2-endprobe-win-f` (QoS 2, 720 s + end probe) | 3 | B A A B B A (reversed, so each arm leads one scenario) | same |
| `basic-p2p-1k-short` (300 s, cache_server bootstrap on) | 2 | A B B A | `pr3606-wakeup-off-bootstrap` / `pr3606-wakeup-on-bootstrap` |

Cost: setup about 15 min, 12 x about 17 min (100K), 4 x about 8 min (p2p) = about 251 min, 4.2 h. At the unverified list price of about $3.8/h for the
fleet that is about $16; the guard (`max_lifetime_minutes` 300, 5 h) bounds the worst case at about $19 and ends the instances by itself.

## Launch (after the user approves the spend, one login, and the run list in their own session)

One table-driver call on the controller, detached; results go to S3 per run, `driver.log` keeps the sequence; `STOP_ON_FAILURE=1` ends the list at the
first crash, failed run or tmpfs guard abort. Entries are `scenario@arm`.

```
NO_DUMPS=1 CRASH_DIR=/var/log/zilla-crash FINE_REC=1 STOP_ON_FAILURE=1 BUCKET=<bucket> setsid nohup bin/table-driver.sh \
  mqtt-kafka-100k-endprobe-win-f@pr3606-wakeup-off mqtt-kafka-100k-endprobe-win-f@pr3606-wakeup-on mqtt-kafka-100k-endprobe-win-f@pr3606-wakeup-on \
  mqtt-kafka-100k-endprobe-win-f@pr3606-wakeup-off mqtt-kafka-100k-endprobe-win-f@pr3606-wakeup-off mqtt-kafka-100k-endprobe-win-f@pr3606-wakeup-on \
  mqtt-kafka-100k-q2-endprobe-win-f@pr3606-wakeup-on mqtt-kafka-100k-q2-endprobe-win-f@pr3606-wakeup-off mqtt-kafka-100k-q2-endprobe-win-f@pr3606-wakeup-off \
  mqtt-kafka-100k-q2-endprobe-win-f@pr3606-wakeup-on mqtt-kafka-100k-q2-endprobe-win-f@pr3606-wakeup-on mqtt-kafka-100k-q2-endprobe-win-f@pr3606-wakeup-off \
  basic-p2p-1k-short@pr3606-wakeup-off-bootstrap basic-p2p-1k-short@pr3606-wakeup-on-bootstrap \
  basic-p2p-1k-short@pr3606-wakeup-on-bootstrap basic-p2p-1k-short@pr3606-wakeup-off-bootstrap > /dev/null 2>&1 < /dev/null &
```

## Analysis

```
bin/arm-compare.py <downloaded run dirs or tgz files> [--threshold-ms 100] [--scenario mqtt-kafka-100k-endprobe-win-f]
bin/probe-tails.py <run>            # the per-run detail behind one row
```

`arm-compare.py` groups by scenario and arm and prints per run and per arm (min..max) the probe p50/p99/p99.9/max, seconds above the threshold, bursts
versus smear, GC pauses and safepoints, host CPU and context switches, and the engine worker threads' CPU and voluntary/involuntary context switches.
It claims no significance: with 2 or 3 runs per arm it marks a figure only when the arm ranges do not overlap, and it says that a gap smaller than the
earlier run-to-run spread of identical runs supports nothing.

## Checked locally (no AWS) and not

`bin/dryrun/dry-run.sh` runs the real harness on one machine with tiny scenarios (QoS 1, QoS 2, idle gap) and a local Kafka and Zilla from the same
image: `scenario@arm` parsing, both arms, the live command line capture, probe logs, `rec_clock`, the recorders, `gc.log.gz`, summary fields,
`probe-tails.py`, `STOP_ON_FAILURE`. Not exercised until the real run: the ansible deploy itself, controller S3/SSM paths, EBS/CloudWatch parts,
multi-host ssh, `ss`-based diagnostics, chrony offsets, and the overhead of `FINE_REC=1` at 100K.
