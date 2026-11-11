#!/usr/bin/env bash
# EXPERIMENTAL Atto-owned, single-topic, EPHEMERAL Kafka TCP bridge.
# Requires real local compiler; NEVER host-implements the partition log.
set -euo pipefail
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
if [[ ! -d "$compiler/target/classes" || ! -s "$compiler/target/conformance-classpath.txt" ]]; then
  echo "NOT_EXECUTED: built Java compiler/classpath not found" >&2
  exit 69
fi
guest="$root/guest/kafka_partition_stdio.atto"
if [[ ! -f "$guest" || -L "$guest" ]]; then
  echo "NOT_EXECUTED: reviewed .atto guest missing or symlink" >&2
  exit 66
fi
command -v javac >/dev/null || { echo "JDK 21+ required" >&2; exit 69; }
command -v java >/dev/null || { echo "JDK 21+ required" >&2; exit 69; }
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
exec java -cp "$dir" KafkaAttoTcpBridge "$port" -- \
  java -cp "$dir:$cp" AttoKafkaGuestMain "$guest"
