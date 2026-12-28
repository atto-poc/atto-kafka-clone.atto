#!/usr/bin/env bash
# EXPERIMENTAL Atto-owned, single-topic, EPHEMERAL Kafka TCP bridge.
# Requires real local compiler; NEVER host-implements the partition log.
set -euo pipefail
# This historical subprocess/stdio bridge performs BLOCKING socket and pipe
# I/O. It is NOT an async Atto server and MUST NEVER be a default run path.
# Opt-in is allowed only for loopback-only diagnostic compatibility tests.
if [[ "${ATTO_ALLOW_BLOCKING_LEGACY_DIAGNOSTIC:-}" != "I_ACCEPT_LOCAL_BLOCKING_IO" ]]; then
  echo "BLOCKED: legacy synchronous TCP/stdio bridge; use a native Atto async NIO guest instead." >&2
  echo "For isolated loopback diagnostics ONLY, set ATTO_ALLOW_BLOCKING_LEGACY_DIAGNOSTIC=I_ACCEPT_LOCAL_BLOCKING_IO." >&2
  exit 77
fi
if (( $# < 1 || $# > 2 )); then
  echo "usage: $0 /absolute/oreslang-source.java-checkout [port(default=19092)]" >&2
  exit 64
fi
root="$(cd "$(dirname "$0")/.." && pwd -P)"
compiler="$(cd "$1" && pwd -P)"
port="${2:-19092}"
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
exec java -cp "$dir" KafkaAttoTcpBridge "$port" -- \
  java -cp "$dir:$cp" AttoKafkaGuestMain "$guest"
