#!/usr/bin/env bash
# Linux M5 kernel RLIMIT_FSIZE EFBIG + real Rust pre-fsync cancellation.
# No Python; no mocks for disk I/O. Java guest double is HOST_ONLY.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd -P)"
for tool in cargo rustc javac java git; do command -v "$tool" >/dev/null || exit 69; done
if [[ "$(uname -s)" != Linux ]]; then
  echo "M5_KERNEL_TEST_NOT_EXECUTED=non-linux" >&2
  exit 69
fi
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
echo "M5_KAFKA_SOURCE_HEAD=$(git -C "$root" rev-parse HEAD)"
echo "M5_KAFKA_SOURCE_TREE=$(git -C "$root" rev-parse 'HEAD^{tree}')"
cargo test --offline --manifest-path "$root/rust/Cargo.toml" \
  --test atk3_m5_kernel_limits -- --nocapture
cargo test --offline --manifest-path "$root/rust/Cargo.toml" \
  --features fault-injection --test atk3_m5_cancel_lease -- --nocapture
cargo build --offline --manifest-path "$root/rust/Cargo.toml" \
  --features fault-injection --bin kafka_disk_primitive
disk="$root/rust/target/debug/kafka_disk_primitive"
test -x "$disk"
mkdir -p "$tmp/classes"
javac --release 21 -d "$tmp/classes" \
  "$root/bridge/KafkaWire.java" "$root/bridge/KafkaRecords.java" \
  "$root/bridge/KafkaRequests.java" "$root/bridge/KafkaResponses.java" \
  "$root/bridge/KafkaAttoTcpBridge.java" \
  "$root/bridge/KafkaDurableGuestDouble.java" \
  "$root/bridge/KafkaAtk3M5CancellationTest.java"
(
  cd "$root"
  java -ea -cp "$tmp/classes" KafkaAtk3M5CancellationTest \
    --disk "$disk" --guest \
    "$(command -v java)" -cp "$tmp/classes" KafkaDurableGuestDouble normal
)
echo "M5_RUST_KERNEL_EFBIG_AND_SUPERVISOR_CANCEL=EXECUTED_PASS"
echo "M5_ACTOR_EVIDENCE=HOST_ONLY_NOT_REAL_ATTO"
