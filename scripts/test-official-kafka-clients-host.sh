#!/usr/bin/env bash
# TEST-ONLY official Kafka Java client against TEST-ONLY Java actor stub.
# Passing this test NEVER proves a real Atto compiler/guest was executed.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd -P)"
for tool in java javac mvn; do
  command -v "$tool" >/dev/null || { echo "Missing $tool" >&2; exit 69; }
done
tmp="$(mktemp -d)"
server_pid=""
cleanup() {
  if [[ -n "$server_pid" ]]; then kill "$server_pid" 2>/dev/null || true; wait "$server_pid" 2>/dev/null || true; fi
  rm -rf "$tmp"
}
trap cleanup EXIT
mvn -q -f "$root/tests/official-client/pom.xml" \
  -DincludeScope=test dependency:build-classpath -Dmdep.outputFile="$tmp/deps.txt"
deps="$(cat "$tmp/deps.txt")"
mkdir -p "$tmp/classes"
javac --release 21 -d "$tmp/classes" \
  "$root/bridge/KafkaWire.java" \
  "$root/bridge/KafkaRecords.java" \
  "$root/bridge/KafkaRequests.java" \
  "$root/bridge/KafkaResponses.java" \
  "$root/bridge/KafkaProtocolProbe.java" \
  "$root/bridge/KafkaWireTest.java" \
  "$root/bridge/KafkaTcpProbeTest.java" \
  "$root/bridge/PartitionDiskLog.java" \
  "$root/bridge/KafkaAttoTcpBridge.java" \
  "$root/bridge/KafkaBridgeHostTest.java"
javac --release 21 -cp "$tmp/classes:$deps" -d "$tmp/classes" \
  "$root/tests/official-client/KafkaOfficialClientContractTest.java"
port="${1:-19092}"
if [[ ! "$port" =~ ^[0-9]{1,5}$ ]] || ((10#$port < 1 || 10#$port > 65535)); then
  echo "invalid loopback port" >&2; exit 64
fi
java -cp "$tmp/classes" KafkaAttoTcpBridge "$port" -- \
  java -cp "$tmp/classes" KafkaBridgeHostTest test-guest-normal \
  > "$tmp/server.out" 2> "$tmp/server.err" &
server_pid=$!
if ! java -cp "$tmp/classes:$deps" KafkaOfficialClientContractTest --port "$port" 128; then
  echo "HOST_ONLY_OFFICIAL_KAFKA_CLIENT=FAIL" >&2
  tail -n 80 "$tmp/server.err" >&2 || true
  exit 1
fi
echo "HOST_ONLY_OFFICIAL_KAFKA_JAVA_CLIENT=EXECUTED_PASS TEST_DOUBLE=YES ATTO_GUEST=NOT_EXECUTED"
