#!/usr/bin/env bash
# Equal-workload Kafka 3.9.1 client benchmark: Java TEST DOUBLE vs REAL Atto.
# Both use identical Java wire adapter, one-record Produce, fsync-every-append.
# Fail closed when real compiler head/tree is missing. No fake Atto results.
set -euo pipefail
if (( $# < 1 || $# > 3 )); then
  echo "usage: $0 /exact/oreslang-source.java [BASE_PORT=19092] [COUNT=128]" >&2
  exit 64
fi
root="$(cd "$(dirname "$0")/.." && pwd -P)"
compiler="$(cd "$1" && pwd -P)"
base_port="${2:-19092}"
count="${3:-128}"
if [[ ! "$base_port" =~ ^[0-9]{1,5}$ ]] || ((10#$base_port < 1 || 10#$base_port > 65534)); then exit 64; fi
if [[ ! "$count" =~ ^[0-9]{1,6}$ ]] || ((10#$count < 1 || 10#$count > 100000)); then exit 64; fi
if [[ ! "${ATTO_COMPILER_EXPECTED_HEAD:-}" =~ ^[0-9a-f]{40}$ ]]; then
  echo "ATTO=NOT_EXECUTED: compiler HEAD pin required" >&2; exit 64
fi
for tool in java javac mvn git; do command -v "$tool" >/dev/null || exit 69; done
echo "PERF_KAFKA_HEAD=$(git -C "$root" rev-parse HEAD)"
echo "PERF_KAFKA_TREE=$(git -C "$root" rev-parse 'HEAD^{tree}')"
echo "PERF_COMPILER_PIN=$ATTO_COMPILER_EXPECTED_HEAD"
java -version 2>&1 | head -n 1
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
mkdir -p "$tmp/classes" "$tmp/java-disk" "$tmp/atto-disk"
javac --release 21 -d "$tmp/classes" \
  "$root/bridge/KafkaWire.java" \
  "$root/bridge/KafkaRecords.java" \
  "$root/bridge/KafkaRequests.java" \
  "$root/bridge/KafkaResponses.java" \
  "$root/bridge/PartitionDiskLog.java" \
  "$root/bridge/KafkaAttoTcpBridge.java" \
  "$root/bridge/KafkaBridgeHostTest.java" \
  "$root/bridge/KafkaProtocolProbe.java" \
  "$root/bridge/KafkaWireTest.java"
javac --release 21 -cp "$tmp/classes:$deps" -d "$tmp/classes" \
  "$root/tests/official-client/KafkaOfficialClientPerf.java"

wait_ready() {
  local marker="$1"
  for ((i=0; i<600; i++)); do
    if ! kill -0 "$pid" 2>/dev/null; then
      tail -n 70 "$tmp/server.err" >&2 || true
      echo "BROKER_EXITED_BEFORE_READY=$marker" >&2; exit 1
    fi
    if grep -Fq "$marker" "$tmp/server.err"; then return; fi
    sleep 0.2
  done
  tail -n 70 "$tmp/server.err" >&2 || true
  echo "BROKER_TIMEOUT=$marker" >&2; exit 1
}

echo "=== Java guest-double baseline, fsync-every-append ==="
java -cp "$tmp/classes" KafkaAttoTcpBridge "$base_port" \
  --durable-dir "$tmp/java-disk" -- \
  java -cp "$tmp/classes" KafkaBridgeHostTest test-guest-normal \
  > "$tmp/server.out" 2> "$tmp/server.err" &
pid=$!
wait_ready "ATTO_KAFKA_EXPERIMENTAL_DURABLE=127.0.0.1:$base_port"
java -cp "$tmp/classes:$deps" KafkaOfficialClientPerf "$base_port" "$count" JAVA_GUEST_DOUBLE
kill "$pid" 2>/dev/null || true
wait "$pid" 2>/dev/null || true
pid=""

echo "=== Real compiler-backed Atto guest, fsync-every-append ==="
: > "$tmp/server.out"
: > "$tmp/server.err"
bash "$root/scripts/run-atto-kafka-loopback.sh" "$compiler" "$((base_port+1))" "$tmp/atto-disk" \
  > "$tmp/server.out" 2> "$tmp/server.err" &
pid=$!
wait_ready "ATTO_KAFKA_EXPERIMENTAL_DURABLE=127.0.0.1:$((base_port+1))"
java -cp "$tmp/classes:$deps" KafkaOfficialClientPerf "$((base_port+1))" "$count" ATTO_REAL_GUEST
echo "PERF_COMPARISON=EXECUTED_CORRECTNESS_PASS; see measured JSON above"
