#!/usr/bin/env bash
# Real native LLVM compiler + Clang execution of Kafka scalar .atto.
# NOT a native LLVM actor/broker and NOT a Java/GraalVM comparison.
set -euo pipefail
if [[ $# -ne 1 ]]; then
  echo 'usage: test-kafka-llvm-scalar.sh /absolute/oreslang-source.llvm' >&2
  exit 64
fi
for tool in git cmake ninja clang llvm-config; do
  command -v "$tool" >/dev/null || { echo "NOT_EXECUTED: missing $tool" >&2; exit 69; }
done
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
llvm="$(cd "$1" && pwd -P)"
for item in KAFKA_SOURCE_EXPECTED_HEAD LLVM_SOURCE_EXPECTED_HEAD; do
  if [[ ! "${!item:-}" =~ ^[0-9a-f]{40}$ ]]; then
    echo "NOT_EXECUTED: $item requires pinned SHA" >&2
    exit 65
  fi
done
if [[ "$(git -C "$root" rev-parse HEAD)" != "$KAFKA_SOURCE_EXPECTED_HEAD" ]] ||
   [[ "$(git -C "$llvm" rev-parse HEAD)" != "$LLVM_SOURCE_EXPECTED_HEAD" ]] ||
   [[ -n "$(git -C "$root" status --porcelain --untracked-files=no)" ]] ||
   [[ -n "$(git -C "$llvm" status --porcelain --untracked-files=no)" ]]; then
  echo "NOT_EXECUTED: dirty or mismatched source HEAD" >&2
  exit 65
fi
fixture="$root/guest/kafka_partition_scalar_native.atto"
durable="$root/guest/kafka_partition_durable_stdio.atto"
test -f "$fixture" && test -f "$durable" && test ! -L "$fixture" && test ! -L "$durable"
echo "KAFKA_SOURCE_SHA=$(git -C "$root" rev-parse HEAD)"
echo "KAFKA_SOURCE_TREE=$(git -C "$root" rev-parse 'HEAD^{tree}')"
echo "KAFKA_LLVM_FIXTURE_BLOB=$(git -C "$root" hash-object "$fixture")"
echo "KAFKA_DURABLE_ACTOR_BLOB=$(git -C "$root" hash-object "$durable")"
echo "LLVM_SOURCE_SHA=$(git -C "$llvm" rev-parse HEAD)"
echo "LLVM_SOURCE_TREE=$(git -C "$llvm" rev-parse 'HEAD^{tree}')"
echo "LLVM_VERSION=$(llvm-config --version)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
cmake -G Ninja -S "$llvm" -B "$tmp/llvm-build" -DBUILD_TESTING=OFF \
  -DCMAKE_BUILD_TYPE=Release -DLLVM_DIR="$(llvm-config --cmakedir)"
cmake --build "$tmp/llvm-build" --target oreslang-llvmc --parallel 2
compiler="$tmp/llvm-build/oreslang-llvmc"
test -x "$compiler"
"$compiler" "$fixture" > "$tmp/kafka.ll" 2> "$tmp/compile.err"
test -s "$tmp/kafka.ll" && test ! -s "$tmp/compile.err"
for opt in O0 O2; do
  clang "-$opt" -Werror -Wno-override-module -x ir "$tmp/kafka.ll" -o "$tmp/kafka-$opt"
  set +e
  "$tmp/kafka-$opt" > "$tmp/$opt.stdout" 2> "$tmp/$opt.stderr"
  status=$?
  set -e
  test "$status" -eq 42 && test ! -s "$tmp/$opt.stdout" && test ! -s "$tmp/$opt.stderr"
  echo "ATTO_KAFKA_LLVM_SCALAR_$opt=EXECUTED_PASS exit=42"
done
# A safe failure is *not* evidence of running the Kafka actor.
if "$compiler" "$durable" > "$tmp/durable.ll" 2> "$tmp/durable.err"; then
  echo "LLVM_KAFKA_FULL_ACTOR_UNEXPECTEDLY_COMPILED: needs runtime proof" >&2
  exit 1
fi
test ! -s "$tmp/durable.ll" && test -s "$tmp/durable.err"
echo "ATTO_KAFKA_LLVM_DURABLE_ACTOR=UNSUPPORTED_FAIL_CLOSED"
llvm_actor="$llvm/tests/fixtures/kafka_partition_actor_native.atto"
kafka_actor="$root/guest/kafka_partition_actor_native.atto"
test -f "$llvm_actor" && test -f "$kafka_actor"
test "$(git hash-object "$kafka_actor")" = "$(git hash-object "$llvm_actor")"
echo "KAFKA_NATIVE_ACTOR_BLOB=$(git hash-object "$kafka_actor")"
bash "$llvm/tests/native_kafka_scalar_execution.sh" "$compiler"
echo "ATTO_KAFKA_LLVM_TCP_BROKER=NOT_EXECUTED"
echo "ATTO_KAFKA_LLVM_FSYNC=NOT_EXECUTED"
