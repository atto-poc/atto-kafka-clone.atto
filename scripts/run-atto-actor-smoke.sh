#!/usr/bin/env bash
# Compiler-backed Atto actor smoke. Never substitute a host-only implementation.
set -euo pipefail
if (( $# != 1 )); then
  echo "usage: $0 /absolute/oreslang-source.java-checkout" >&2
  exit 64
fi
root="$(cd "$(dirname "$0")/.." && pwd -P)"
compiler="$(cd "$1" && pwd -P)"
guest="$root/guest/partition_actor_smoke.atto"
if [[ ! -f "$guest" || -L "$guest" ]]; then
  echo "NOT_EXECUTED: fixture missing or symlink" >&2
  exit 66
fi
if [[ ! -d "$compiler/target/classes" || ! -s "$compiler/target/conformance-classpath.txt" ]]; then
  echo "NOT_EXECUTED: compiler build/classpath missing" >&2
  exit 69
fi
for tool in javac java git diff; do
  command -v "$tool" >/dev/null || { echo "NOT_EXECUTED: $tool unavailable" >&2; exit 69; }
done
echo "ATTO_GUEST_SHA=$(git -C "$root" hash-object guest/partition_actor_smoke.atto)"
echo "COMPILER_SHA=$(git -C "$compiler" rev-parse HEAD)"
classpath="$compiler/target/classes:$(cat "$compiler/target/conformance-classpath.txt")"
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT
javac --release 21 -cp "$classpath" -d "$scratch" "$root/bridge/AttoKafkaGuestMain.java"
java -cp "$scratch:$classpath" AttoKafkaGuestMain "$guest" > "$scratch/out.txt"
if ! diff -u "$root/guest/partition_actor_smoke.expected" "$scratch/out.txt"; then
  echo "ATTO_KAFKA_ACTOR_SMOKE=FAILED" >&2
  exit 1
fi
echo "ATTO_KAFKA_ACTOR_SMOKE=EXECUTED_PASS"
