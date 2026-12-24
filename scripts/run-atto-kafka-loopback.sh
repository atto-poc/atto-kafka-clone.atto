#!/usr/bin/env bash
# EXPERIMENTAL Atto-owned, single-topic, Kafka TCP bridge (durable mode opt-in).
# Requires real local compiler; NEVER host-implements the partition log.
set -euo pipefail
if (( $# < 1 || $# > 3 )); then
  echo "usage: $0 /absolute/oreslang-source.java-checkout [port(default=19092)] [absolute-durable-dir]" >&2
  exit 64
fi
root="$(cd "$(dirname "$0")/.." && pwd -P)"
compiler="$(cd "$1" && pwd -P)"
port="${2:-19092}"
durable_dir="${3:-}"
if [[ -n "$durable_dir" && "$durable_dir" != /* ]]; then
  echo "durable directory must be absolute" >&2; exit 64
fi
if [[ ! "$port" =~ ^[0-9]{1,5}$ ]] || (( 10#$port < 1 || 10#$port > 65535 )); then
  echo "invalid port" >&2
  exit 64
fi
# Refuse a stale, unpinned or modified compiler source tree.
expected="${ATTO_COMPILER_EXPECTED_HEAD:-}"
if [[ ! "$expected" =~ ^[0-9a-f]{40}$ ]]; then
  echo "NOT_EXECUTED: ATTO_COMPILER_EXPECTED_HEAD must be exact 40-hex SHA" >&2
  exit 64
fi
actual="$(git -C "$compiler" rev-parse --verify HEAD)"
if [[ "$actual" != "$expected" ]] ||
   [[ -n "$(git -C "$compiler" status --porcelain --untracked-files=no)" ]]; then
  echo "NOT_EXECUTED: compiler tracked source dirty or head differs from pin" >&2
  exit 65
fi
command -v mvn >/dev/null || { echo "NOT_EXECUTED: Maven required" >&2; exit 69; }
test -f "$compiler/pom.xml" || { echo "NOT_EXECUTED: compiler pom missing" >&2; exit 69; }
echo "COMPILER_EXACT_HEAD=$actual"
echo "COMPILER_EXACT_TREE=$(git -C "$compiler" rev-parse 'HEAD^{tree}')"
# Ensure target/classes and dependency classpath correspond to checked-out code.
mvn -B -ntp -f "$compiler/pom.xml" '-P!native-thread-unix' \
  -DskipTests clean compile dependency:build-classpath \
  "-Dmdep.outputFile=$compiler/target/conformance-classpath.txt"
if [[ ! -d "$compiler/target/classes" || ! -s "$compiler/target/conformance-classpath.txt" ]]; then
  echo "NOT_EXECUTED: fresh compiler build/classpath missing" >&2
  exit 69
fi
guest="$root/guest/kafka_partition_stdio.atto"
if [[ ! -f "$guest" || -L "$guest" ]]; then
  echo "NOT_EXECUTED: reviewed .atto guest missing or symlink" >&2
  exit 66
fi
command -v javac >/dev/null || { echo "JDK 21+ required" >&2; exit 69; }
command -v java >/dev/null || { echo "JDK 21+ required" >&2; exit 69; }
echo "ATTO_KAFKA_SOURCE_HEAD=$(git -C "$root" rev-parse --verify HEAD)"
echo "ATTO_KAFKA_SOURCE_TREE=$(git -C "$root" rev-parse 'HEAD^{tree}')"
echo "ATTO_GUEST_SHA=$(git -C "$root" hash-object guest/kafka_partition_stdio.atto)"
echo "COMPILER_SHA=$(git -C "$compiler" rev-parse HEAD)"
dir="$(mktemp -d)"
trap 'rm -rf "$dir"' EXIT
cp="$compiler/target/classes:$(cat "$compiler/target/conformance-classpath.txt")"
javac --release 21 -cp "$cp" -d "$dir" "$root/bridge/AttoKafkaGuestMain.java"
javac --release 21 -d "$dir" \
  "$root/bridge/KafkaWire.java" \
  "$root/bridge/KafkaRecords.java" \
  "$root/bridge/KafkaRequests.java" \
  "$root/bridge/KafkaResponses.java" \
  "$root/bridge/PartitionDiskLog.java" \
  "$root/bridge/KafkaAttoTcpBridge.java"
# Force real compiler-backed actor/mailbox/stdio execution BEFORE opening TCP.
# This is an IPC smoke, not Kafka wire conformance or durability evidence.
if ! java -cp "$dir:$cp" AttoKafkaGuestMain "$guest" \
    < "$root/guest/kafka_partition_stdio.input" > "$dir/guest.out"; then
  echo "ATTO_KAFKA_REAL_GUEST=FAILED (no listener opened)" >&2
  exit 1
fi
if ! diff -u "$root/guest/kafka_partition_stdio.expected" "$dir/guest.out"; then
  echo "ATTO_KAFKA_REAL_GUEST_TRANSCRIPT=FAILED (no listener opened)" >&2
  exit 1
fi
echo "ATTO_KAFKA_REAL_GUEST_IPC=EXECUTED_PASS"
# Durable mode MUST be accepted by the compiled guest, not inferred from Java
# transport/test-double tests. Exact bytes and ack order are authoritative.
if ! java -cp "$dir:$cp" AttoKafkaGuestMain "$guest" \
    < "$root/guest/kafka_partition_durable.input" > "$dir/durable-guest.out"; then
  echo "ATTO_KAFKA_DURABLE_GUEST_PREFLIGHT=FAILED_NO_LISTENER" >&2
  exit 1
fi
if ! diff -u "$root/guest/kafka_partition_durable.expected" "$dir/durable-guest.out"; then
  echo "ATTO_KAFKA_DURABLE_TRANSCRIPT=FAILED_NO_LISTENER" >&2
  exit 1
fi
echo "ATTO_KAFKA_DURABLE_GUEST_PREFLIGHT=EXECUTED_PASS"
# Prove random-access cursor and bounded range IPC are accepted by the real
# compiler, not just the Java stand-in. Fixed 17-bit cursor, no string cast.
if ! java -cp "$dir:$cp" AttoKafkaGuestMain "$guest" \
    < "$root/guest/kafka_partition_range.input" > "$dir/range-guest.out"; then
  echo "ATTO_KAFKA_RANGE_GUEST_PREFLIGHT=FAILED_NO_LISTENER" >&2
  exit 1
fi
if ! diff -u "$root/guest/kafka_partition_range.expected" "$dir/range-guest.out"; then
  echo "ATTO_KAFKA_RANGE_GUEST_TRANSCRIPT=FAILED_NO_LISTENER" >&2
  exit 1
fi
echo "ATTO_KAFKA_RANGE_GUEST_PREFLIGHT=EXECUTED_PASS"
if [[ -n "$durable_dir" ]]; then
  exec java -cp "$dir" KafkaAttoTcpBridge "$port" --durable-dir "$durable_dir" -- \
    java -cp "$dir:$cp" AttoKafkaGuestMain "$guest"
fi
exec java -cp "$dir" KafkaAttoTcpBridge "$port" -- \
  java -cp "$dir:$cp" AttoKafkaGuestMain "$guest"
