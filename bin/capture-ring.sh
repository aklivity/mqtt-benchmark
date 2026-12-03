#!/usr/bin/env bash
# Packet capture of the MQTT and Kafka ports on the Zilla host for part of a run (run as root on that host; started by bin/run-scenario.sh with TCPDUMP=1).
#   capture-ring.sh start <delay_s> <duration_s> <mqtt_port> [iface]  sleeps delay_s, then captures duration_s seconds into /dev/shm/pcap/ring.pcap
#                                                                  (headers plus 64 bytes of payload: -s 96) and exits by itself
#   capture-ring.sh collect <run_id> <client_private_ip>          reads the probe's source ports on stdin (one per line); after the capture has
#                                                                  finished it writes /dev/shm/pcap/probe.pcap.gz (the probe flows only) and
#                                                                  kafka.pcap.gz (every flow on port 9092), compresses the whole ring to
#                                                                  /var/tmp/ring-<run_id>.pcap.gz (stays on the host), and prints the sizes and tcpdump's counts
# The ring is on tmpfs (the host had 38 GiB or more available during runs; the capture is about 45 MB/s). tcpdump's own count of packets dropped by the
# kernel is in /dev/shm/pcap/tcpdump.err and in the collect output.
set -u
DIR=/dev/shm/pcap
nic() { ip route show default | sed -n 's/.* dev \([^ ]*\).*/\1/p' | head -1; }
case "${1:-}" in
  start)
    delay=${2:-300}; dur=${3:-60}; port=${4:-7183}; iface=${5:-$(nic)}
    mkdir -p "$DIR"; rm -f "$DIR"/*
    sleep "$delay"
    date +%s%3N > "$DIR/start_ms"
    timeout -s INT "$((dur + 5))" tcpdump -i "$iface" -nn -s 96 -B 262144 -w "$DIR/ring.pcap" "tcp port $port or tcp port 9092" 2> "$DIR/tcpdump.err" &
    pid=$!
    sleep "$dur"; kill -INT "$pid" 2>/dev/null; wait "$pid" 2>/dev/null
    date +%s%3N > "$DIR/end_ms"; touch "$DIR/done"
    ;;
  collect)
    run=${2:?run id}; ip=${3:?client ip}
    for _ in $(seq 1 120); do [ -e "$DIR/done" ] && break; sleep 1; done
    ports=$(cat | tr '\n' ' ')
    expr="host $ip and ("; sep=""
    for p in $ports; do expr="$expr${sep}tcp port $p"; sep=" or "; done; expr="$expr)"
    tcpdump -nn -r "$DIR/ring.pcap" -w "$DIR/probe.pcap" "$expr" 2>&1 | tail -1
    tcpdump -nn -r "$DIR/ring.pcap" -w "$DIR/kafka.pcap" "tcp port 9092" 2>&1 | tail -1
    gzip -1 -f "$DIR/probe.pcap" "$DIR/kafka.pcap"
    gzip -1 -c "$DIR/ring.pcap" > "/var/tmp/ring-$run.pcap.gz"
    echo "start_ms $(cat "$DIR/start_ms" 2>/dev/null) end_ms $(cat "$DIR/end_ms" 2>/dev/null)"
    echo "tcpdump: $(tr '\n' ' ' < "$DIR/tcpdump.err" 2>/dev/null)"
    ls -l "$DIR" "/var/tmp/ring-$run.pcap.gz" 2>&1 | awk '{print $5, $9}'
    rm -f "$DIR/ring.pcap"
    ;;
  *) echo "usage: capture-ring.sh start|collect ..." >&2; exit 2 ;;
esac
