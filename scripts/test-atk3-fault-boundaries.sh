#!/usr/bin/env bash
# HOST-ONLY Kafka actor double; real Rust ATK3 physical storage, never Atto.
# Compiles explicit fault-injection binary; production builds never use this.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd -P)"
for tool in cargo rustc javac java git; do
  command -v "$tool" >/dev/null || { echo "MISSING_TEST_TOOL=$tool" >&2; exit 69; }
done
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
echo "ATK3_SOURCE_SHA=$(git -C "$root" rev-parse HEAD)"
echo "ATK3_SOURCE_TREE=$(git -C "$root" rev-parse 'HEAD^{tree}')"
echo "ATK3_TEST_SCOPE=JAVA_ACTOR_DOUBLE_AND_REAL_RUST_STORAGE"
cargo test --offline --manifest-path "$root/rust/Cargo.toml" \
  --features fault-injection --all-targets -- --nocapture
cargo build --offline --manifest-path "$root/rust/Cargo.toml" \
  --features fault-injection --bin kafka_disk_primitive
fault_disk="$root/rust/target/debug/kafka_disk_primitive"
test -x "$fault_disk"
mkdir -p "$tmp/classes"
javac --release 21 -d "$tmp/classes" \
  "$root/bridge/KafkaWire.java" \
  "$root/bridge/KafkaRecords.java" \
  "$root/bridge/KafkaRequests.java" \
  "$root/bridge/KafkaResponses.java" \
  "$root/bridge/KafkaAttoTcpBridge.java" \
  "$root/bridge/KafkaDurableGuestDouble.java" \
  "$root/bridge/KafkaAtk3FaultBoundaryTest.java"
(
  cd "$root"
  java -ea -cp "$tmp/classes" KafkaAtk3FaultBoundaryTest \
    --disk "$fault_disk" --guest \
    "$(command -v java)" -cp "$tmp/classes" KafkaDurableGuestDouble normal
)
echo "ATK3_HOST_ONLY_FAULT_BOUNDARIES=EXECUTED_PASS"
