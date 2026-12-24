#!/usr/bin/env bash
# Measurements are JAVA_GUEST_DOUBLE only; never label them Atto throughput.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd -P)"
port="${1:-19092}"
count="${2:-128}"
if [[ ! "$port" =~ ^[0-9]{1,5}$ ]] || ((10#$port < 1 || 10#$port > 65535)); then exit 64; fi
if [[ ! "$count" =~ ^[0-9]{1,6}$ ]] || ((10#$count < 1 || 10#$count > 100000)); then exit 64; fi
for tool in java javac mvn; do command -v "$tool" >/dev/null || exit 69; done
tmp="$(mktemp -d)"
pid=""
cleanup() {
  if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  rm -rf "$tmp"
}
trap cleanup EXIT
mvn -q -f "$root/tests/official-client/pom.xml" \
  -DincludeScope=test dependency:build-classpath -Dmdep.outputFile="$tmp/deps.txt"
deps="$(cat "$tmp/deps.txt")"
mkdir -p "$tmp/classes" "$tmp/disk"
javac --release 21 -d "$tmp/classes" \
  "$root/bridge/KafkaWire.java" \
  "$root/bridge/KafkaRecords.java" \
  "$root/bridge/KafkaRequests.java" \
  "$root/bridge/KafkaResponses.java" \
  "$root/bridge/KafkaProtocolProbe.java" \
  "$root/bridge/KafkaWireTest.java" \
  "$root/bridge/PartitionDiskLog.java" \
  "$root/bridge/KafkaAttoTcpBridge.java" \
  "$root/bridge/KafkaBridgeHostTest.java"
javac --release 21 -cp "$tmp/classes:$deps" -d "$tmp/classes" \
  "$root/tests/official-client/KafkaOfficialClientPerf.java"
java -cp "$tmp/classes" KafkaAttoTcpBridge "$port" --durable-dir "$tmp/disk" -- \
  java -cp "$tmp/classes" KafkaBridgeHostTest test-guest-normal \
  > "$tmp/broker.out" 2> "$tmp/broker.err" &
pid=$!
ready="ATTO_KAFKA_EXPERIMENTAL_DURABLE=127.0.0.1:$port"
for ((i=0; i<120; i++)); do
  if ! kill -0 "$pid" 2>/dev/null; then
    tail -n 60 "$tmp/broker.err" >&2; exit 1
  fi
  if grep -Fq "$ready" "$tmp/broker.err"; then break; fi
  sleep 0.2
done
grep -Fq "$ready" "$tmp/broker.err" || { tail -n 80 "$tmp/broker.err" >&2; exit 1; }
java -cp "$tmp/classes:$deps" KafkaOfficialClientPerf "$port" "$count" JAVA_GUEST_DOUBLE
echo "ATTO_PERF=NOT_EXECUTED; JAVA_GUEST_DOUBLE_ONLY=YES"
