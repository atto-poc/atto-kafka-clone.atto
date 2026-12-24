#!/usr/bin/env bash
# Real kill -9, reopen same ATK1 log and verify via official Kafka Java clients.
# Mode MUST be --java-double (CI host-only) or exact full compiler checkout.
set -euo pipefail
if (( $# < 1 || $# > 3 )); then
  echo "usage: $0 --java-double|/pinned/compiler [BASE_PORT=19092] [COUNT=128]" >&2
  exit 64
fi
root="$(cd "$(dirname "$0")/.." && pwd -P)"
mode="$1"
port="${2:-19092}"
count="${3:-128}"
if [[ ! "$port" =~ ^[0-9]{1,5}$ ]] || ((10#$port < 1 || 10#$port > 65534)); then exit 64; fi
if [[ ! "$count" =~ ^[0-9]{1,5}$ ]] || ((10#$count < 1 || 10#$count > 10000)); then exit 64; fi
for tool in java javac mvn; do command -v "$tool" >/dev/null || exit 69; done
if [[ "$mode" != "--java-double" ]]; then
  if [[ ! "${ATTO_COMPILER_EXPECTED_HEAD:-}" =~ ^[0-9a-f]{40}$ ]]; then
    echo "ATTO_GUEST=NOT_EXECUTED: compiler SHA required" >&2; exit 64
  fi
  compiler="$(cd "$mode" && pwd -P)"
  echo "ATTO_COMPILER_PIN=$ATTO_COMPILER_EXPECTED_HEAD"
fi
tmp="$(mktemp -d)"
pid=""
cleanup() {
  if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  rm -rf "$tmp"
}
trap cleanup EXIT
diagnose() {
  code=$?
  echo "M2_DIAGNOSTIC_EXIT=$code MODE=$mode" >&2
  tail -n 100 "$tmp/server.err" >&2 || true
  tail -n 30 "$tmp/server.out" >&2 || true
  exit "$code"
}
trap diagnose ERR
mvn -q -f "$root/tests/official-client/pom.xml" \
  -DincludeScope=test dependency:build-classpath -Dmdep.outputFile="$tmp/deps.txt"
deps="$(cat "$tmp/deps.txt")"
mkdir -p "$tmp/classes" "$tmp/disk"
javac --release 21 -cp "$deps" -d "$tmp/classes" \
  "$root/tests/official-client/KafkaOfficialClientRestartTest.java"
if [[ "$mode" == "--java-double" ]]; then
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
fi
label="ATTO_REAL_GUEST"
if [[ "$mode" == "--java-double" ]]; then label="JAVA_GUEST_DOUBLE"; fi
launch() {
  local current_port="$1"
  : > "$tmp/server.err"
  if [[ "$mode" == "--java-double" ]]; then
    java -cp "$tmp/classes" KafkaAttoTcpBridge "$current_port" --durable-dir "$tmp/disk" -- \
      java -cp "$tmp/classes" KafkaBridgeHostTest test-guest-normal \
      > "$tmp/server.out" 2> "$tmp/server.err" &
  else
    bash "$root/scripts/run-atto-kafka-loopback.sh" "$compiler" "$current_port" "$tmp/disk" \
      > "$tmp/server.out" 2> "$tmp/server.err" &
  fi
  pid=$!
  local ready="ATTO_KAFKA_EXPERIMENTAL_DURABLE=127.0.0.1:$current_port"
  for ((i=0; i<1800; i++)); do
    if ! kill -0 "$pid" 2>/dev/null; then
      tail -n 80 "$tmp/server.err" >&2 || true
      echo "RECOVERY_BROKER_NOT_STARTED=$label" >&2; exit 1
    fi
    if grep -Fq "$ready" "$tmp/server.err"; then return; fi
    sleep 0.2
  done
  tail -n 80 "$tmp/server.err" >&2 || true
  echo "RECOVERY_BROKER_TIMEOUT=$label" >&2; exit 1
}
echo "RECOVERY_SOURCE_SHA=$(git -C "$root" rev-parse HEAD)"
echo "RECOVERY_SOURCE_TREE=$(git -C "$root" rev-parse 'HEAD^{tree}')"
echo "RECOVERY_MODE=$label fsync=each_append"

launch "$port"
java -cp "$tmp/classes:$deps" KafkaOfficialClientRestartTest write "$port" 0 "$count"
kill -KILL "$pid"
wait "$pid" 2>/dev/null || true
pid=""
echo "BROKER_FORCIBLY_KILLED=YES"

launch "$((port+1))"
java -cp "$tmp/classes:$deps" KafkaOfficialClientRestartTest verify "$((port+1))" 0 "$count"
java -cp "$tmp/classes:$deps" KafkaOfficialClientRestartTest write "$((port+1))" "$count" 8
java -cp "$tmp/classes:$deps" KafkaOfficialClientRestartTest verify "$((port+1))" 0 "$((count+8))"
echo "RECOVERY_KILL_RESTART=EXECUTED_PASS guest=$label count=$((count+8))"
