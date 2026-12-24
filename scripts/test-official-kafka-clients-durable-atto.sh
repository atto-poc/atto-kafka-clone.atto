#!/usr/bin/env bash
# Compiler-backed Atto guest, real Kafka Java clients, Rust fsync, forced restart.
# Not a host-only actor double. CI must execute against an exact pinned compiler tree.
set -euo pipefail
if (( $# < 1 || $# > 4 )); then
  echo "usage: $0 /absolute/oreslang-source.java [PORT=19092] [FIRST=1000] [SECOND=1000]" >&2
  exit 64
fi
root="$(cd "$(dirname "$0")/.." && pwd -P)"
compiler="$(cd "$1" && pwd -P)"
port=19092
first=1000
second=1000
if (( $# >= 2 )); then port="$2"; fi
if (( $# >= 3 )); then first="$3"; fi
if (( $# >= 4 )); then second="$4"; fi
for value in "$port" "$first" "$second"; do
  if [[ ! "$value" =~ ^[0-9]{1,5}$ ]]; then exit 64; fi
done
if ((10#$port < 1 || 10#$port > 65535 || 10#$first < 1 || 10#$first > 10000 ||
    10#$second < 1 || 10#$second > 10000 || 10#$first + 10#$second > 100000)); then
  echo "invalid port or record count" >&2; exit 64
fi
for tool in git cargo rustc mvn javac java cmp grep timeout; do
  command -v "$tool" >/dev/null || { echo "NOT_EXECUTED: missing $tool" >&2; exit 69; }
done
if [[ ! "$ATTO_COMPILER_EXPECTED_HEAD" =~ ^[0-9a-f]{40}$ ]] ||
   [[ "$(git -C "$compiler" rev-parse --verify HEAD)" != "$ATTO_COMPILER_EXPECTED_HEAD" ]] ||
   [[ -n "$(git -C "$compiler" status --porcelain --untracked-files=no)" ]]; then
  echo "NOT_EXECUTED: dirty/unpinned compiler checkout" >&2; exit 65
fi
test -f "$compiler/pom.xml"
test -f "$root/tests/official-client/pom.xml"
guest="$root/guest/kafka_partition_durable_stdio.atto"
test -f "$guest" && test ! -L "$guest"
echo "KAFKA_SOURCE_SHA=$(git -C "$root" rev-parse HEAD)"
echo "KAFKA_SOURCE_TREE=$(git -C "$root" rev-parse 'HEAD^{tree}')"
echo "KAFKA_DURABLE_GUEST_BLOB=$(git -C "$root" hash-object guest/kafka_partition_durable_stdio.atto)"
echo "COMPILER_SOURCE_SHA=$(git -C "$compiler" rev-parse HEAD)"
echo "COMPILER_SOURCE_TREE=$(git -C "$compiler" rev-parse 'HEAD^{tree}')"
echo "RUST_TOOLCHAIN=$(rustc --version)"
tmp="$(mktemp -d)"
pid=""
cleanup() {
  local status=$?
  if (( status != 0 )); then
    echo "ATTO_KAFKA_DURABLE_FAILURE_EXIT=$status" >&2
    if [[ -s "$tmp/server.err" ]]; then
      echo "----- last broker stderr (bounded) -----" >&2
      tail -n 120 "$tmp/server.err" >&2 || true
    fi
    if [[ -s "$tmp/server.out" ]]; then
      echo "----- last broker stdout (bounded) -----" >&2
      tail -n 40 "$tmp/server.out" >&2 || true
    fi
    if [[ -s "$tmp/actor.err" ]]; then
      echo "----- compiler preflight stderr (bounded) -----" >&2
      tail -n 40 "$tmp/actor.err" >&2 || true
    fi
  fi
  if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  rm -rf "$tmp"
}
trap cleanup EXIT
mvn -B -ntp -f "$compiler/pom.xml" '-P!native-thread-unix' -DskipTests \
  clean compile dependency:build-classpath \
  "-Dmdep.outputFile=$compiler/target/conformance-classpath.txt"
test -s "$compiler/target/conformance-classpath.txt"
compiler_cp="$compiler/target/classes:$(cat "$compiler/target/conformance-classpath.txt")"
mvn -B -ntp -f "$root/tests/official-client/pom.xml" -DincludeScope=test \
  dependency:build-classpath "-Dmdep.outputFile=$tmp/client-classpath.txt"
test -s "$tmp/client-classpath.txt"
client_cp="$(cat "$tmp/client-classpath.txt")"
mkdir -p "$tmp/classes" "$tmp/data"
javac --release 21 -cp "$compiler_cp" -d "$tmp/classes" \
  "$root/bridge/AttoKafkaGuestMain.java"
javac --release 21 -d "$tmp/classes" \
  "$root/bridge/KafkaWire.java" "$root/bridge/KafkaRecords.java" \
  "$root/bridge/KafkaRequests.java" "$root/bridge/KafkaResponses.java" \
  "$root/bridge/KafkaAttoTcpBridge.java"
javac --release 21 -cp "$tmp/classes:$compiler_cp" -d "$tmp/classes" \
  "$root/bridge/KafkaRuntimeSupervisorMain.java" \
  "$root/bridge/KafkaM5PhysicalTakeoverTest.java" \
  "$root/bridge/KafkaM6ActorIngressTest.java"
javac --release 21 -cp "$tmp/classes:$client_cp" -d "$tmp/classes" \
  "$root/tests/official-client/KafkaOfficialClientContractTest.java"
cargo build --offline --release --manifest-path "$root/rust/Cargo.toml" \
  --bin kafka_disk_primitive
disk="$root/rust/target/release/kafka_disk_primitive"
test -x "$disk"
java -cp "$tmp/classes:$compiler_cp" KafkaM5PhysicalTakeoverTest \
  "$disk" "$tmp/m5-physical" "$root/fixtures/kafka_magic2_one_record.hex"
java -cp "$tmp/classes:$compiler_cp" KafkaM6ActorIngressTest \
  "$disk" "$tmp/m6-real-actor" "$root/fixtures/kafka_magic2_one_record.hex"
if ! java -cp "$tmp/classes:$compiler_cp" AttoKafkaGuestMain "$guest" \
      < "$root/guest/kafka_partition_durable_stdio.input" \
      > "$tmp/actor.out" 2> "$tmp/actor.err"; then
  echo "ATTO_KAFKA_DURABLE_REAL_GUEST_PREFLIGHT=FAIL" >&2
  tail -n 100 "$tmp/actor.err" >&2 || true
  exit 1
fi
if ! cmp -s "$tmp/actor.out" "$root/guest/kafka_partition_durable_stdio.expected"; then
  echo "ATTO_KAFKA_DURABLE_REAL_GUEST_TRANSCRIPT=FAIL" >&2
  diff -u "$root/guest/kafka_partition_durable_stdio.expected" "$tmp/actor.out" >&2 || true
  exit 1
fi
echo "ATTO_KAFKA_DURABLE_REAL_GUEST_PREFLIGHT=EXECUTED_PASS"
if ! java -cp "$tmp/classes:$compiler_cp" AttoKafkaGuestMain "$guest" \
      < "$root/guest/kafka_partition_durable_stale_commit.input" \
      > "$tmp/stale.out" 2> "$tmp/stale.err"; then
  echo "ATTO_KAFKA_STALE_COMMIT_REAL_GUEST=FAIL" >&2
  tail -n 80 "$tmp/stale.err" >&2 || true
  exit 1
fi
if ! cmp -s "$tmp/stale.out" "$root/guest/kafka_partition_durable_stale_commit.expected"; then
  echo "ATTO_KAFKA_STALE_COMMIT_CONFORMANCE=FAIL" >&2
  diff -u "$root/guest/kafka_partition_durable_stale_commit.expected" "$tmp/stale.out" >&2 || true
  exit 1
fi
echo "ATTO_KAFKA_STALE_COMMIT_REAL_GUEST=EXECUTED_PASS"
# M6: actual compiled Atto actor must reject a pending COMMIT with the
# CORRECT generation/token after a trusted actor revocation. Also verify
# a following APPEND (two-line protocol) cannot mutate actor state.
if ! timeout --signal=TERM --kill-after=5s 60s \
      java -cp "$tmp/classes:$compiler_cp" AttoKafkaGuestMain "$guest" \
      < "$root/guest/kafka_partition_durable_revoked_commit.input" \
      > "$tmp/revoked.out" 2> "$tmp/revoked.err"; then
  echo "ATTO_KAFKA_M6_ACTOR_REVOCATION=FAIL" >&2
  tail -n 80 "$tmp/revoked.err" >&2 || true
  exit 1
fi
if ! cmp -s "$tmp/revoked.out" "$root/guest/kafka_partition_durable_revoked_commit.expected"; then
  echo "ATTO_KAFKA_M6_ACTOR_REVOCATION=CONFORMANCE_FAIL" >&2
  diff -u "$root/guest/kafka_partition_durable_revoked_commit.expected" "$tmp/revoked.out" >&2 || true
  exit 1
fi
echo "ATTO_KAFKA_M6_ACTOR_REVOCATION_REAL_GUEST=EXECUTED_PASS"
start_broker() {
  java -cp "$tmp/classes:$compiler_cp" KafkaRuntimeSupervisorMain "$port" \
    --durable "$tmp/data/partition" "$disk" -- \
    java -cp "$tmp/classes:$compiler_cp" AttoKafkaGuestMain "$guest" \
    > "$tmp/server.out" 2> "$tmp/server.err" &
  pid="$!"
  for ((i=0; i<200; i++)); do
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "DURABLE_BROKER=EXITED_BEFORE_READY" >&2
      tail -n 100 "$tmp/server.err" >&2 || true
      return 1
    fi
    if grep -Fq "ATTO_KAFKA_EXPERIMENTAL_DURABLE=127.0.0.1:$port" "$tmp/server.err"; then
      # A real runtime-supervisor admission must have completed before
      # the bridge can announce loopback readiness.
      if ! grep -Fq "ATTO_KAFKA_RUNTIME_SUPERVISOR_GENERATION=" "$tmp/server.err"; then
        echo "ATTO_KAFKA_RUNTIME_SUPERVISOR_NOT_ADMITTED" >&2
        return 1
      fi
      return 0
    fi
    sleep 0.1
  done
  echo "DURABLE_BROKER=TIMEOUT" >&2
  tail -n 100 "$tmp/server.err" >&2 || true
  return 1
}
verify_generation_frames() {
  local expected="$1"
  local ledger="$tmp/data/partition/.supervisor_epoch"
  test -f "$ledger"
  test ! -L "$ledger"
  local bytes
  bytes="$(wc -c < "$ledger")"
  if (( bytes != (expected + 1) * 16 )); then
    echo "DURABLE_SUPERVISOR_GENERATION=FAIL expected=$expected size=$bytes" >&2
    return 1
  fi
  if ! grep -Fxq "ATTO_KAFKA_RUNTIME_SUPERVISOR_GENERATION=$expected" "$tmp/server.err"; then
    echo "RUNTIME_SUPERVISOR_GENERATION_MISMATCH expected=$expected" >&2
    return 1
  fi
  echo "DURABLE_SUPERVISOR_GENERATION=VERIFIED generation=$expected"
  echo "RUNTIME_SUPERVISOR_GENERATION=VERIFIED generation=$expected"
}
start_broker
verify_generation_frames 1
# A supervisor replacement must durably advance its epoch even if no
# records were written during the prior activation.
kill -KILL "$pid"
wait "$pid" 2>/dev/null || true
pid=""
sleep 0.5
start_broker
verify_generation_frames 2
java -cp "$tmp/classes:$client_cp" KafkaOfficialClientContractTest \
  --produce-only --port "$port" "$first"
echo "ATTO_KAFKA_DURABLE_FSYNC_ACK=EXECUTED_PASS count=$first"
kill -KILL "$pid"
wait "$pid" 2>/dev/null || true
pid=""
echo "ATTO_KAFKA_DURABLE_KILL=SIGKILL"
# Rust primitive sees stdin EOF after its supervisor dies and releases its lease.
sleep 0.5
start_broker
verify_generation_frames 3
java -cp "$tmp/classes:$client_cp" KafkaOfficialClientContractTest \
  --consume-only --port "$port" "$first"
echo "ATTO_KAFKA_DURABLE_RESTART_RECOVERY=EXECUTED_PASS records=$first"
java -cp "$tmp/classes:$client_cp" KafkaOfficialClientContractTest \
  --produce-from "$first" --port "$port" "$second"
java -cp "$tmp/classes:$client_cp" KafkaOfficialClientContractTest \
  --consume-from "$first" --port "$port" "$second"
echo "ATTO_KAFKA_DURABLE_OFFSETS_CONTINUOUS=EXECUTED_PASS total=$((first+second))"
echo "ATTO_KAFKA_M2_DURABLE_REAL_ACTOR=EXECUTED_PASS"
