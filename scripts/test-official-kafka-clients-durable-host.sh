#!/usr/bin/env bash
# HOST_ONLY: real Rust disk primitive and TCP bridge, but Java IPC actor double.
# This must NEVER be used to claim Atto guest execution.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd -P)"
port=19093
if (( $# >= 1 )); then port="$1"; fi
if [[ ! "$port" =~ ^[0-9]{1,5}$ ]] || ((10#$port < 1 || 10#$port > 65535)); then exit 64; fi
for tool in mvn java javac cargo git; do command -v "$tool" >/dev/null || exit 69; done
tmp="$(mktemp -d)"
pid=""
cleanup() {
  if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  rm -rf "$tmp"
}
trap cleanup EXIT
echo "KAFKA_SOURCE_SHA=$(git -C "$root" rev-parse HEAD)"
echo "KAFKA_SOURCE_TREE=$(git -C "$root" rev-parse 'HEAD^{tree}')"
echo "ATTO_GUEST=NOT_EXECUTED"
cargo build --offline --manifest-path "$root/rust/Cargo.toml" --bin kafka_disk_primitive
disk="$root/rust/target/debug/kafka_disk_primitive"
test -x "$disk"
mvn -B -ntp -q -f "$root/tests/official-client/pom.xml" -DincludeScope=test \
  dependency:build-classpath "-Dmdep.outputFile=$tmp/deps.txt"
test -s "$tmp/deps.txt"
mkdir -p "$tmp/classes" "$tmp/data"
javac --release 21 -d "$tmp/classes" \
  "$root/bridge/KafkaWire.java" "$root/bridge/KafkaRecords.java" \
  "$root/bridge/KafkaRequests.java" "$root/bridge/KafkaResponses.java" \
  "$root/bridge/KafkaAttoTcpBridge.java" "$root/bridge/KafkaDurableGuestDouble.java"
javac --release 21 -cp "$tmp/classes:$(cat "$tmp/deps.txt")" -d "$tmp/classes" \
  "$root/tests/official-client/KafkaOfficialClientContractTest.java"
start() {
  local mode="$1"
  local -a inject=()
  if [[ -n "${2:-}" ]]; then inject=(env "ATTO_KAFKA_TEST_FAULT=$2"); fi
  "${inject[@]}" java -cp "$tmp/classes" KafkaAttoTcpBridge "$port" \
    --durable-host-only-test-double "$tmp/data/partition" "$disk" -- \
    java -cp "$tmp/classes" KafkaDurableGuestDouble "$mode" \
    > "$tmp/bridge.out" 2> "$tmp/bridge.err" &
  pid="$!"
  for ((i=0; i<200; i++)); do
    if ! kill -0 "$pid" 2>/dev/null; then
      tail -n 100 "$tmp/bridge.err" >&2 || true
      echo "HOST_DURABLE_BRIDGE_FAIL" >&2
      return 1
    fi
    if grep -Fq "ATTO_KAFKA_EXPERIMENTAL_DURABLE=127.0.0.1:$port" "$tmp/bridge.err"; then return; fi
    sleep 0.1
  done
  echo "HOST_DURABLE_BRIDGE_TIMEOUT" >&2
  tail -n 100 "$tmp/bridge.err" >&2 || true
  return 1
}
cp="$tmp/classes:$(cat "$tmp/deps.txt")"
# Direct unsupervised durable mode MUST refuse admission before listening.
if java -cp "$tmp/classes" KafkaAttoTcpBridge "$port" \
     --durable "$tmp/data/partition" "$disk" -- \
     java -cp "$tmp/classes" KafkaDurableGuestDouble normal \
     > "$tmp/unsupervised.out" 2> "$tmp/unsupervised.err"; then
  echo "HOST_ONLY_UNSUPERVISED_DURABLE_UNEXPECTEDLY_STARTED" >&2
  exit 1
fi
grep -Fq "durable Kafka requires runtime-supervisor launcher" "$tmp/unsupervised.err"
echo "UNSUPERVISED_DURABLE_BRIDGE_REJECTED=EXECUTED_PASS"
start normal
java -cp "$cp" KafkaOfficialClientContractTest --produce-only --port "$port" 128
kill -KILL "$pid"
wait "$pid" 2>/dev/null || true
pid=""
sleep 0.5
start normal
java -cp "$cp" KafkaOfficialClientContractTest --consume-only --port "$port" 128
java -cp "$cp" KafkaOfficialClientContractTest --produce-from 128 --port "$port" 32
java -cp "$cp" KafkaOfficialClientContractTest --consume-from 128 --port "$port" 32
echo "HOST_ONLY_DURABLE_KAFKA_RESTART=PASS 160_records ATTO_GUEST=NOT_EXECUTED"
kill -KILL "$pid"
wait "$pid" 2>/dev/null || true
pid=""
sleep 0.5
start early-ack
if java -cp "$cp" KafkaOfficialClientContractTest --produce-from 160 --port "$port" 1 \
     > "$tmp/early-ack.out" 2> "$tmp/early-ack.err"; then
  echo "HOST_ONLY_EARLY_ACTOR_ACK_UNEXPECTEDLY_SUCCEEDED" >&2
  exit 1
fi
kill -KILL "$pid"
wait "$pid" 2>/dev/null || true
pid=""
sleep 0.5
start normal
java -cp "$cp" KafkaOfficialClientContractTest --produce-from 160 --port "$port" 1
java -cp "$cp" KafkaOfficialClientContractTest --consume-from 160 --port "$port" 1
echo "HOST_ONLY_PREMATURE_ACK_REJECTED=PASS no_persisted_phantom_offset ATTO_GUEST=NOT_EXECUTED"
# The debug-only Rust helper aborts after the index fsync, but before the
# separate .acked checkpoint. A Kafka success must NOT reach the caller.
# A complete but unacknowledged disk record can still be found after restart:
# the client error is ambiguous, not proof that the write was rolled back.
kill -KILL "$pid"
wait "$pid" 2>/dev/null || true
pid=""
sleep 0.5
start normal before_ack_checkpoint
if java -cp "$cp" KafkaOfficialClientContractTest --produce-from 161 --port "$port" 1 \
     > "$tmp/fault.out" 2> "$tmp/fault.err"; then
  echo "HOST_ONLY_INJECTED_FSYNC_FAILURE_RETURNED_SUCCESS" >&2
  exit 1
fi
kill -KILL "$pid"
wait "$pid" 2>/dev/null || true
pid=""
sleep 0.5
start normal
java -cp "$cp" KafkaOfficialClientContractTest --consume-from 161 --port "$port" 1
java -cp "$cp" KafkaOfficialClientContractTest --produce-from 162 --port "$port" 1
java -cp "$cp" KafkaOfficialClientContractTest --consume-from 162 --port "$port" 1
echo "HOST_ONLY_FSYNC_FAULT_NO_FALSE_ACK=PASS ambiguous_write_recovered_at_offset=161 ATTO_GUEST=NOT_EXECUTED"
