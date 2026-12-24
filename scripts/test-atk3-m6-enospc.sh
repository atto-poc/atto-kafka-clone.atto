#!/usr/bin/env bash
# Genuine Linux kernel ENOSPC against an isolated 8MiB mounted tmpfs.
# NEVER fill /dev/shm globally or the runner root filesystem.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd -P)"
if [[ "$(uname -s)" != Linux ]]; then
  echo "M6_REAL_ENOSPC=NOT_EXECUTED_NON_LINUX" >&2; exit 69
fi
for tool in cargo rustc javac java git findmnt mountpoint sudo df; do
  command -v "$tool" >/dev/null || { echo "M6_MISSING_TOOL=$tool" >&2; exit 69; }
done
if (( $# > 0 )) && [[ "$1" != "--guest" ]]; then
  echo "usage: bash scripts/test-atk3-m6-enospc.sh [--guest real-Atto-command...]" >&2; exit 64
fi
temp="$(mktemp -d)"
mnt="$temp/isolated-tmpfs"
mkdir "$mnt"
mounted=0
cleanup() {
  if (( mounted )); then
    sudo umount "$mnt" || { echo "M6_TMPFS_UNMOUNT_FAILED=YES" >&2; exit 1; }
  fi
  rm -rf "$temp"
}
trap cleanup EXIT
# Test runner needs mount capability; if unavailable, FAIL rather than
# reporting a synthetic or zero-step substitute for a real kernel ENOSPC.
sudo mount -t tmpfs -o "size=8m,mode=0700,uid=$(id -u),gid=$(id -g)" tmpfs "$mnt"
mounted=1
[[ "$(findmnt -n --mountpoint "$mnt" -o FSTYPE)" = tmpfs ]] || exit 65
test "$(findmnt -n --mountpoint "$mnt" -o TARGET)" = "$mnt"
echo "M6_PRIVATE_MOUNT_FSTYPE=$(findmnt -n --mountpoint "$mnt" -o FSTYPE)"
echo "M6_PRIVATE_MOUNT_SIZE=$(findmnt -n --mountpoint "$mnt" -o SIZE)"
echo "M6_SOURCE_SHA=$(git -C "$root" rev-parse HEAD)"
echo "M6_SOURCE_TREE=$(git -C "$root" rev-parse 'HEAD^{tree}')"

# No fault-injection feature: these are actual kernel out-of-space failures.
ATK3_M6_MOUNT_ROOT="$mnt" cargo test --offline --manifest-path "$root/rust/Cargo.toml" \
  --features m6-enospc --test atk3_m6_enospc -- --nocapture --test-threads=1
cargo build --offline --manifest-path "$root/rust/Cargo.toml" \
  --no-default-features --bin kafka_disk_primitive
disk="$root/rust/target/debug/kafka_disk_primitive"
test -x "$disk"

mkdir -p "$temp/classes"
javac --release 21 -d "$temp/classes" \
 "$root/bridge/KafkaWire.java" "$root/bridge/KafkaRecords.java" \
 "$root/bridge/KafkaRequests.java" "$root/bridge/KafkaResponses.java" \
 "$root/bridge/KafkaAttoTcpBridge.java" \
 "$root/bridge/KafkaDurableGuestDouble.java" \
 "$root/bridge/KafkaAtk3M6EnospcTest.java"
(
  cd "$root"
  java -ea -cp "$temp/classes" KafkaAtk3M6EnospcTest \
    --mount-root "$mnt" --disk "$disk" --guest \
    "$(command -v java)" -cp "$temp/classes" KafkaDurableGuestDouble normal
)
echo "M6_NATIVE_RUST_AND_JAVA_DOUBLE_REAL_ENOSPC=EXECUTED_PASS"
echo "M6_ATTO_GUEST=NOT_EXECUTED_IN_HOST_ONLY_PHASE"

if (( $# > 0 )); then
  shift
  if (( $# == 0 )); then echo "M6_GUEST_ARGS_MISSING=YES" >&2; exit 64; fi
  (
    cd "$root"
    java -ea -cp "$temp/classes" KafkaAtk3M6EnospcTest \
      --mount-root "$mnt" --disk "$disk" --guest "$@"
  )
  echo "M6_REAL_ATTO_ENOSPC=EXECUTED_PASS"
fi
echo "M6_PRIVATE_TMPFS_ENOSPC_COMPLETE=EXECUTED_PASS"
