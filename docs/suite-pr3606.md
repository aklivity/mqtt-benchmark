# The suite on the PR #3606 stack

One fleet, one `bin/table-driver.sh` call on the controller with the scenarios in this order (each scenario redeploys Zilla clean; a scenario file's
`ARM_FILE` names its deploy settings; `STOP_ON_FAILURE=1` ends the list after a crash, a failed run or a tmpfs guard abort):

```
NO_DUMPS=1 CRASH_DIR=/var/log/zilla-crash BUCKET=<bucket> nohup bin/table-driver.sh \
  mqtt-kafka-100k-endprobe-win-f mqtt-kafka-100k-q2-endprobe-win-f \
  basic-conn-10k-short basic-p2p-1k-short basic-p2p-1k-q2-short basic-fanout-1-1k-short basic-fanout-1-1k-q2-short basic-sharedsub-1k-5-short \
  mqtt-kafka-100k-endprobe-win-f mqtt-kafka-100k-q2-endprobe-win-f
```

| Scenario | Window | cache_server bootstrap | End-of-run stall probe |
|---|---|---|---|
| `mqtt-kafka-100k-endprobe-win-f` (QoS 1), `mqtt-kafka-100k-q2-endprobe-win-f` (QoS 2) | 720 s | off | yes |
| `basic-conn-10k-short` | 300 s hold | off | no (no publishers) |
| `basic-p2p-1k-short`, `basic-p2p-1k-q2-short`, `basic-fanout-1-1k-short`, `basic-fanout-1-1k-q2-short` | 300 s | on | yes |
| `basic-sharedsub-1k-5-short` | 300 s | on | no (probe topics would match the shared filter) |

`summary.json` reports `broker_log` (exception lines, error event lines, worker deaths, whether the bootstrap block was on) for every scenario and
`end_probe` where the probe ran. The fetch cache stays on the root volume; the engine and produce directories are on tmpfs (24 GiB and 16 GiB).
