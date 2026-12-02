# Per-publish probe log and the one second recorders

Why: the probe reported only final percentiles and a counter every 5 s, which cannot say whether a heavy tail is a few bursts or a steady smear
(see the 5 s in-flight analysis: for the QoS 1 runs of the PR #3606 suite the 5 s ticks did not see the latency the probe reported). Nothing here
changes what a run offers to the broker; the recorders are separate processes.

## What is collected

| File in the results | What | Resolution | Switch |
|---|---|---|---|
| `probe-log.csv.gz`, `probe-log-idle.csv.gz`, `probe-log-end.csv.gz` | every probe publish: `conn,seq,send_wall_ms,send_mono_ms,phase_ms,lat1_ms,lat2_ms,flag` (lat1 = PUBACK, PUBREC for QoS 2, PINGRESP for QoS 0; lat2 = PUBCOMP; flag ok / timeout / disconnected). The header line records the probe's start on the wall and monotonic clocks and its ticker offset. | per publish | always |
| `clock-offsets.txt` | each host's clock minus the control host's, by the round trip of `date` over ssh (best of 7; error at most rtt/2 plus ssh jitter), and chrony's own figure | once at the start | with the recorder (`REC=1` or `DIAG=1`) |
| `recorder-broker.tgz`: `broker/cpustat.tsv` | host CPU per second, total and per cpu | 1 s | recorder |
| `broker/threads.tsv` | per-thread CPU per second (`engine/worker#N` threads: the kernel cuts the name to 15 characters, so a worker is identified by its creation order, ascending tid, unless a thread dump is taken) | 1 s | recorder |
| `tmpfs/tmpfs-produce.tsv` | produce tmpfs bytes used, files, new files per second | 1 s | recorder |
| `tmpfs/budgets.tsv` | per-worker produce budget remaining and watchers (all workers) | 15 s; **1 s with `FINE_REC=1`** (full scan every 15 s, in between only the produce budgets) | recorder; `FINE_REC=1` |
| `fine/sockets.tsv` | host TCP counters per second: retransmits, listen overflows and drops, backlog drops, timeouts, established sockets, socket memory | 1 s | `FINE_REC=1` |
| `fine/sockq.tsv` | Recv-Q and Send-Q of the established sockets on the MQTT port: count, sum, maximum, non-empty | 5 s | `FINE_REC=1` |
| `recorder-kafka.tgz`: `kfine/kafka-sizes.tsv` | size of the active segment of every partition of the main topic (byte rate into Kafka per second; records exactly only from the 10 s end offsets in `offsets/offsets.tsv`) | 1 s | `FINE_REC=1` |
| `recorder-client-N.tgz`: `metrics/series.txt` | emqtt-bench counters of each load generator | 5 s; **1 s with `FINE_REC=1`** | recorder; `FINE_REC=1` |
| `gc.log.gz` | the JVM's GC and safepoint log with timestamps (`-Xlog:gc*,safepoint`), no flight recorder | per event | deploy with `-e zilla_gc_log=true` |

`FINE_REC=1` is an environment variable of `bin/run-scenario.sh` (pass it through `bin/table-driver.sh`'s environment). The probe's publishes are no
longer on a grid: each connection starts at its own random offset inside the first second (seeded by the run and the connection number) and the
progress ticker starts 2.37 s in, so neither the publishes nor the ticks line up with each other. The per-connection phase is in the log.

## Cost and what could not be collected

Not measured yet (no run has used these): the figures below are estimates from what each recorder does, to be replaced by a measured comparison of a
`FINE_REC=1` run against an earlier run.
- socket queue scan: reads every socket of the host once every 5 s (about 100,000 lines at 100K connections): an estimated 0.1-0.2 s of one core per scan, 2-4% of one core of 32 on the Zilla host; counters per second are a few small file reads;
- budgets at 1 s: 32 reads of 24 bytes a second; Kafka sizes: 16 `stat` calls a second; probe log: 100 rows a second into a 1 MB gzipped file for a 720 s run;
- client series at 1 s: one `curl` of the emqtt-bench `/metrics` page per port a second instead of every 5 s: the page size and the load generators' headroom decide the cost, unknown;
- GC and safepoint log: volume and overhead unknown at 100K connections (a log line per collection and per safepoint).
Not collected: a per-worker identity of the CPU threads without a thread dump (creation order is assumed); the busiest single cpu per second is in `cpustat.tsv` but the analysis uses the host mean; the Kafka message rate per second is a byte rate (records from the 10 s offsets only); socket queue depths are every 5 s, not per second; per-partition latency (the probe's connections are not mapped to partitions or workers); anything inside Zilla (no per-stream timings exist).

## Reading it

`python3 -I bin/probe-tails.py <run directory or results tgz>` (add `--stage lat2` for PUBCOMP, `--threshold-ms 100,1000`). It prints, for the measurement window: the
per-second p50/p99/max summary and the worst seconds; the seconds above each threshold and their positions; bursts (runs of consecutive seconds above a threshold: start, duration,
peak) and how many different seconds hold slow publishes and what share of them the 10 worst seconds hold (burst-like when a few seconds hold most, smear-like when
many seconds each hold a few); the breakdown per connection (are the slow publishes from a few connections?), per phase of the 1 s publish cycle and per phase relative to the 5 s ticker
(is the slowness tied to a phase?); a log-bucket histogram of all publishes; and the correlation (Pearson r over the shared seconds, plus the series' mean in the 10 slowest
seconds against its overall mean) of the per-second share of slow publishes with every recorder series present, shifted by the clock offsets. It lists
correlations only and names no cause. A run without the new files prints what is missing; the runs of 1 and 2 December 2026 predate the log. Tests: `bin/test_probe_tails.py`,
`bin/test_recorders.py`, `bin/test_puback_probe.py`, `bin/test_budgets.py` (synthetic data); the shell paths in `bin/run-scenario.sh` (probe log collection, `rec_clock`, the fine recorders, `gc.log.gz`) and the
deploy variable `zilla_gc_log` are untested until a run.

## Kafka broker Produce stage metrics (`KAFKA_JMX=1`)

Splits a PUBACK into the Zilla leg and the Kafka leg. The arm sets `kafka_jmx: true` (the broker container then serves JMX on 127.0.0.1:9999, host-local, no
authentication; every `docker exec kafka` in the harness clears `JMX_PORT`, so the tools still start) and the run sets `KAFKA_JMX=1` (with `FINE_REC=1`).
`bin/record-kafka-jmx.sh` runs Kafka's JmxTool inside the broker container every second and writes `kjmx/jmx.csv` into `recorder-kafka.tgz`:
Produce `RequestQueueTimeMs`, `LocalTimeMs`, `RemoteTimeMs`, `ResponseQueueTimeMs`, `ResponseSendTimeMs`, `TotalTimeMs`, the request rate,
`NetworkProcessorAvgIdlePercent` and `RequestHandlerAvgIdlePercent`. `bin/kafka-jmx.py <run or tgz>` prints each series; `bin/probe-tails.py` adds them to
its correlation table.

What the figures are: Kafka keeps its request-time histograms in a reservoir that decays over about five minutes, so their p50/p99/max/mean show a slowly
moving level, not the latency of the second; only the request count and the idle shares are exact per second. Use them to see which stage a rise in
latency sits in (queue, append, replication, response), not to time individual seconds. Tested locally (the real JmxTool against a Kafka 4.1.1
container, through the dry run); not yet run on AWS, where it costs one extra small JVM on the Kafka host.
