#!/usr/bin/env bash
# Records the Kafka broker's Produce request stage metrics and idle shares from JMX, once per interval (default 1 s), until <outdir>/stop exists.
# Runs on the Kafka host; needs the broker started with kafka_jmx=true (JMX on 127.0.0.1:9999 inside the host network).
# Usage: record-kafka-jmx.sh <outdir> [interval_ms]
# Writes <outdir>/jmx.csv: the output of kafka's JmxTool (a `time,"epoch ms"` line, then one `mbean:Attribute,"value"` line per attribute, per report).
# The request histograms are Kafka's biased (exponentially decaying) reservoirs: their percentiles, Mean and Max describe roughly the last five minutes,
# not the one interval; only the Count (and the idle meters' Count) gives per-interval figures. bin/kafka-jmx.py says which is which.
out=${1:?outdir}; interval=${2:-1000}
mkdir -p "$out"
M=kafka.network:type=RequestMetrics
args=()
for n in TotalTimeMs RequestQueueTimeMs LocalTimeMs RemoteTimeMs ResponseQueueTimeMs ResponseSendTimeMs; do
  args+=(--object-name "$M,name=$n,request=Produce")
done
args+=(--object-name "$M,name=RequestsPerSec,request=Produce,version=*"
       --object-name "kafka.network:type=SocketServer,name=NetworkProcessorAvgIdlePercent"
       --object-name "kafka.server:type=KafkaRequestHandlerPool,name=RequestHandlerAvgIdlePercent")
# the JmxTool JVM runs inside the broker container (JMX_PORT cleared so that it does not try to serve JMX itself); a small heap keeps it cheap
docker exec -e JMX_PORT= -e KAFKA_JMX_OPTS= -e KAFKA_HEAP_OPTS="-Xms64m -Xmx128m" kafka /opt/kafka/bin/kafka-run-class.sh \
  org.apache.kafka.tools.JmxTool --jmx-url service:jmx:rmi:///jndi/rmi://127.0.0.1:9999/jmxrmi "${args[@]}" \
  --reporting-interval "$interval" --report-format csv > "$out/jmx.csv" 2> "$out/jmx.err" &
tool=$!
while [ ! -e "$out/stop" ] && kill -0 "$tool" 2>/dev/null; do sleep 1; done
# stop the JmxTool JVM inside the container (killing the docker client alone would leave it running)
docker exec kafka sh -c 'for p in /proc/[0-9]*; do grep -qa '[J]mxTool' $p/cmdline 2>/dev/null && kill ${p#/proc/}; done' 2>/dev/null || true
kill "$tool" 2>/dev/null; wait "$tool" 2>/dev/null
touch "$out/done"
