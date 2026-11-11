#!/usr/bin/env bash
# Real Kafka Java producer/consumer -> TCP bridge -> compiled Atto actor.
# No fake guest classes. Intended for a PRIVATE, exact-blob compiler source
# carrier, not full-head compiler certification. Java/Rust tests, no Python.
set -euo pipefail
if (( $# != 4 )); then
  echo "usage: $0 /compiler-carrier-checkout /kafka-source-mirror PORT COUNT" >&2
  exit 64
fi
compiler="$(cd "$1" && pwd -P)"
kafka="$(cd "$2" && pwd -P)"
port="$3"
count="$4"
if [[ ! "$port" =~ ^[0-9]{1,5}$ ]] || (( 10#$port < 1 || 10#$port > 65535 )); then
  echo "invalid loopback port" >&2
  exit 64
fi
if [[ ! "$count" =~ ^[0-9]{1,4}$ ]] || (( 10#$count < 1 || 10#$count > 2000 )); then
  echo "invalid record count" >&2
  exit 64
fi
for tool in git javac java mvn cmp grep; do
  command -v "$tool" >/dev/null || { echo "NOT_EXECUTED: missing $tool" >&2; exit 69; }
done
if [[ ! "${ATTO_CARRIER_EXPECTED_SHA:-}" =~ ^[0-9a-f]{40}$ ]] ||
   [[ ! "${ATTO_KAFKA_SOURCE_SHA:-}" =~ ^[0-9a-f]{40}$ ]]; then
  echo "NOT_EXECUTED: exact carrier and Kafka source SHA env required" >&2
  exit 64
fi
actual="$(git -C "$compiler" rev-parse --verify HEAD)"
if [[ "$actual" != "$ATTO_CARRIER_EXPECTED_SHA" ]] ||
   [[ -n "$(git -C "$compiler" status --porcelain --untracked-files=all)" ]]; then
  echo "NOT_EXECUTED: carrier commit/working tree does not match pin" >&2
  exit 65
fi
test -f "$compiler/pom.xml"
test -f "$kafka/tests/official-client/pom.xml"
guest="$kafka/guest/kafka_partition_stdio.atto"
test -f "$guest" && test ! -L "$guest"
echo "CARRIER_SHA=$actual"
echo "CARRIER_TREE=$(git -C "$compiler" rev-parse 'HEAD^{tree}')"
echo "KAFKA_SOURCE_SHA=$ATTO_KAFKA_SOURCE_SHA"
echo "KAFKA_GUEST_BLOB=$(git -C "$compiler" hash-object "$guest")"
echo "JAVA_TOOLCHAIN=$(javac -version 2>&1)"
echo "COMPILER_SOURCE_SCOPE=PARTIAL_362_BLOB_CARRIER"
tmp="$(mktemp -d)"
pid=""
cleanup() {
  if [[ -n "$pid" ]]; then
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  rm -rf "$tmp"
}
trap cleanup EXIT
# Clean removes stale generated compiler classes from prior branch builds.
mvn -B -ntp -f "$compiler/pom.xml" '-P!native-thread-unix' \
  -DskipTests clean compile dependency:build-classpath \
  "-Dmdep.outputFile=$compiler/target/conformance-classpath.txt"
test -s "$compiler/target/conformance-classpath.txt"
compiler_cp="$compiler/target/classes:$(cat "$compiler/target/conformance-classpath.txt")"
mvn -B -ntp -f "$kafka/tests/official-client/pom.xml" \
  -DincludeScope=test dependency:build-classpath \
  "-Dmdep.outputFile=$tmp/client-classpath.txt"
test -s "$tmp/client-classpath.txt"
client_cp="$(cat "$tmp/client-classpath.txt")"
mkdir -p "$tmp/classes"
javac --release 21 -cp "$compiler_cp" -d "$tmp/classes" \
  "$kafka/bridge/AttoKafkaGuestMain.java" \
  "$kafka/bridge/KafkaWire.java" \
  "$kafka/bridge/KafkaRecords.java" \
  "$kafka/bridge/KafkaRequests.java" \
  "$kafka/bridge/KafkaResponses.java" \
  "$kafka/bridge/PartitionDiskLog.java" \
  "$kafka/bridge/KafkaAttoTcpBridge.java"
javac --release 21 -cp "$tmp/classes:$client_cp" -d "$tmp/classes" \
  "$kafka/tests/official-client/KafkaOfficialClientContractTest.java"
# Must execute the REAL .atto mailbox/stdio transcript before binding TCP.
if ! java -cp "$tmp/classes:$compiler_cp" AttoKafkaGuestMain "$guest" \
     < "$kafka/guest/kafka_partition_stdio.input" \
     > "$tmp/preflight.out" 2> "$tmp/preflight.err"; then
  echo "ATTO_KAFKA_COMPILER_PREFLIGHT=FAIL_NO_LISTENER" >&2
  tail -n 60 "$tmp/preflight.err" >&2 || true
  exit 1
fi
if ! cmp -s "$kafka/guest/kafka_partition_stdio.expected" "$tmp/preflight.out"; then
  echo "ATTO_KAFKA_TRANSCRIPT=FAIL_NO_LISTENER" >&2
  diff -u "$kafka/guest/kafka_partition_stdio.expected" "$tmp/preflight.out" >&2 || true
  exit 1
fi
echo "ATTO_KAFKA_REAL_GUEST_PREFLIGHT=EXECUTED_PASS"
# Launch bridge without compiling, shipping or invoking ANY fake guest class.
java -cp "$tmp/classes" KafkaAttoTcpBridge "$port" -- \
  java -cp "$tmp/classes:$compiler_cp" AttoKafkaGuestMain "$guest" \
  > "$tmp/server.out" 2> "$tmp/server.err" &
pid=$!
ready="ATTO_KAFKA_EXPERIMENTAL_EPHEMERAL=127.0.0.1:$port"
for ((i=0;i<200;i++)); do
  if ! kill -0 "$pid" 2>/dev/null; then
    echo "ATTO_KAFKA_REAL_BRIDGE=EXITED_BEFORE_READY" >&2
    tail -n 80 "$tmp/server.err" >&2 || true
    exit 1
  fi
  if grep -Fq "$ready" "$tmp/server.err"; then break; fi
  sleep 0.1
done
if ! grep -Fq "$ready" "$tmp/server.err"; then
  echo "ATTO_KAFKA_REAL_BRIDGE=TIMEOUT_NO_READY" >&2
  tail -n 80 "$tmp/server.err" >&2 || true
  exit 1
fi
if ! java -cp "$tmp/classes:$client_cp" KafkaOfficialClientContractTest \
     --port "$port" "$count"; then
  echo "ATTO_KAFKA_REAL_CLIENT=FAILED" >&2
  tail -n 100 "$tmp/server.err" >&2 || true
  exit 1
fi
echo "ATTO_KAFKA_REAL_JAVA_CLIENT=EXECUTED_PASS count=$count"
echo "DURABILITY=NOT_EXECUTED REPLICATION=NOT_EXECUTED"
