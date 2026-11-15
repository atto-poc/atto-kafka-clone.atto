#!/usr/bin/env bash
# Official Kafka producer/consumer against actual compiler-backed Atto actor.
# No test double is allowed anywhere in this script.
set -euo pipefail
if (( $# < 1 || $# > 3 )); then
  echo "usage: $0 /absolute/oreslang-source.java [PORT=19092] [COUNT=24]" >&2
  exit 64
fi
root="$(cd "$(dirname "$0")/.." && pwd -P)"
compiler="$(cd "$1" && pwd -P)"
if [[ ! "${ATTO_COMPILER_EXPECTED_HEAD:-}" =~ ^[0-9a-f]{40}$ ]]; then
  echo "NOT_EXECUTED: pin ATTO_COMPILER_EXPECTED_HEAD before running real Atto gate" >&2
  exit 64
fi
port="${2:-19092}"
count="${3:-24}"
for tool in mvn javac java git; do command -v "$tool" >/dev/null || exit 69; done
if [[ ! "$port" =~ ^[0-9]{1,5}$ ]] || ((10#$port<1 || 10#$port>65535)); then exit 64; fi
if [[ ! "$count" =~ ^[0-9]{1,4}$ ]] || ((10#$count<1 || 10#$count>2000)); then exit 64; fi
tmp="$(mktemp -d)"
pid=""
cleanup() {
  if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  rm -rf "$tmp"
}
trap cleanup EXIT
echo "KAFKA_SOURCE_SHA=$(git -C "$root" rev-parse HEAD)"
echo "KAFKA_GUEST_BLOB=$(git -C "$root" hash-object guest/kafka_partition_stdio.atto)"
echo "COMPILER_SHA=$(git -C "$compiler" rev-parse HEAD)"
mvn -q -f "$root/tests/official-client/pom.xml" -DincludeScope=test dependency:build-classpath \
  -Dmdep.outputFile="$tmp/deps.txt"
deps="$(cat "$tmp/deps.txt")"
mkdir -p "$tmp/classes"
javac --release 21 -cp "$deps" -d "$tmp/classes" \
  "$root/tests/official-client/KafkaOfficialClientContractTest.java"
bash "$root/scripts/run-atto-kafka-loopback.sh" "$compiler" "$port" \
  > "$tmp/actor.out" 2> "$tmp/actor.err" &
pid=$!
# Real actor preflight executes before TCP binding; never fall back to host double.
for ((i=0;i<100;i++)); do
  if ! kill -0 "$pid" 2>/dev/null; then
    cat "$tmp/actor.out" "$tmp/actor.err" >&2
    echo "ATTO_GUEST=FAILED_BEFORE_TCP" >&2
    exit 1
  fi
  if grep -q 'ATTO_KAFKA_EXPERIMENTAL_EPHEMERAL=' "$tmp/actor.err"; then break; fi
  sleep 0.1
done
if ! grep -q 'ATTO_KAFKA_EXPERIMENTAL_EPHEMERAL=' "$tmp/actor.err"; then
  echo "ATTO_GUEST=NOT_EXECUTED_NO_LISTENER" >&2; exit 1
fi
java -cp "$tmp/classes:$deps" KafkaOfficialClientContractTest --port "$port" "$count"
echo "ATTO_KAFKA_REAL_GUEST_CLIENT=EXECUTED_PASS records=$count"
