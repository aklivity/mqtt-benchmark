#!/usr/bin/env bash
# Dry run of bin/table-driver.sh and bin/run-scenario.sh on this machine, with no AWS: Docker runs Zilla, Kafka and emqtt-bench on localhost, ssh/scp/aws/ansible-playbook
# are shims (bin/dryrun/shims) and the deploy is bin/dryrun/local-deploy.py, which renders the real commands of deploy/ansible/deploy.yaml.
# Usage: bin/dryrun/dry-run.sh <entry>...      (entries as for table-driver: scenario or scenario@arm; scenarios from bin/dryrun/scenarios/ are copied in)
# Needs: Docker, the Zilla image named in the arm file, apache/kafka:4.1.1 and an emqtt-bench image (BENCH_IMAGE, default emqx/emqtt-bench:latest), root (sudo), python3 with jinja2 and yaml.
# Results: $DRYRUN_SRC/results/<run> and the local stand-in for S3 in $DRYRUN_S3. It proves the plumbing and the file formats, not performance.
set -u
HERE=$(cd "$(dirname "$0")" && pwd); REPO=$(cd "$HERE/../.." && pwd)
export DRYRUN_DIR=$HERE DRYRUN_SRC=${DRYRUN_SRC:-/tmp/dryrun-src} DRYRUN_S3=${DRYRUN_S3:-/tmp/dryrun-s3}
export BENCH_IMAGE=${BENCH_IMAGE:-emqx/emqtt-bench:latest} BUCKET=dryrun SRC=$DRYRUN_SRC
export BENCH_NOFILE=${BENCH_NOFILE:-20000}
export FINE_REC=${FINE_REC:-1} NO_DUMPS=${NO_DUMPS:-1} CRASH_DIR=/tmp/dryrun-crash
rm -rf "$DRYRUN_SRC" "$DRYRUN_S3"; mkdir -p "$DRYRUN_SRC" "$DRYRUN_S3"
(cd "$REPO" && tar cf - --exclude .git --exclude results --exclude __pycache__ .) | tar xf - -C "$DRYRUN_SRC"
cp "$HERE"/scenarios/*.env "$DRYRUN_SRC/scenarios/"
cat > "$DRYRUN_SRC/deploy/inventory-private.ini" <<INV
[broker]
broker-0 ansible_host=127.0.0.1 private_ip=127.0.0.1
[kafka]
kafka-0 ansible_host=127.0.0.1 private_ip=127.0.0.1
[clients]
client-0 ansible_host=127.0.0.1 private_ip=127.0.0.1
[monitor]
monitor-0 ansible_host=127.0.0.1 private_ip=127.0.0.1
INV
cp "$DRYRUN_SRC/deploy/inventory-private.ini" "$DRYRUN_SRC/deploy/inventory.ini"
mkdir -p /data/kafka /tmp/dryrun-crash
cd "$DRYRUN_SRC" && PATH="$HERE/shims:$PATH" bash bin/table-driver.sh "$@"
echo "dry run finished; results in $DRYRUN_SRC/results"; ls "$DRYRUN_SRC/results"
