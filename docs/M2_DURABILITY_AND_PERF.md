# M2 durability candidate — ATK1 segments and Atto actor commit barrier

**Scope:** one topic (`events`), partition 0, loopback only. No replication,
consumer groups, retention, authentication, NativeAOT or public deployment.

## Ownership and commit protocol

The real `guest/kafka_partition_stdio.atto` actor remains the sole logical
owner of offsets, append ordering, visible records and ack decisions.

1. Kafka TCP codec validates exactly one uncompressed magic-2 record.
2. Bridge pins `MODE_DURABLE` first, then sends `PREPARE` plus hex bytes; Atto actor holds a pending record
   and prints its reserved offset followed by `PREPARED`. No visible append yet.
3. `PartitionDiskLog` verifies monotonicity, persists an ATK1 entry in a
   segment, calls `FileChannel.force(true)` (fsync) synchronously on the
   host filesystem thread, and only then returns to the protocol driver.
4. Bridge sends `COMMIT`; actor publishes pending bytes and replies
   `APPENDED`. Only then may the bridge return Kafka `acks=1` success.
5. If disk fails, actor exits, IPC times out or confirmation is invalid,
   close the child and **never** return a successful ACK.

The host filesystem adapter has an offset continuity *witness*, not a
host-owned queue, offset allocator, transaction engine or message store.
This is a transitional implementation until Atto async filesystem
capabilities (and critical state) are compiler-certified.

## Physical format

Per append, big-endian binary:

| Bytes | Field |
| --- | --- |
| 0–3 | magic ASCII `ATK1` |
| 4–11 | actor-issued base offset (signed nonnegative 64-bit) |
| 12–15 | Kafka batch length (32-bit) |
| 16–19 | CRC32C of bytes 4–15 concatenated with batch |
| 20 onward | exactly one Kafka magic-2 batch (itself CRC32C protected) |

Segments: `%020d.seg`, named for the first offset in that segment;
default rotation 1 MiB; write cap 64 KiB/batch; 100,000 records and
256 MiB logical payload quota. The index is reconstructed by scanning,
not persisted as an untrusted standalone authority. Files are created
with `NOFOLLOW_LINKS`; a per-directory `partition.lock` uses a
nonblocking exclusive `FileLock`. Newly created directories and
segments use parent-directory fsync before accepting writes.

## Recovery and failure model

Broker acquires exclusive lease and validates every segment before opening
TCP. Entry magic, size, monotonic offsets, envelope CRC, nested Kafka CRC,
record-count constraint and segment boundaries are checked. Any
corrupt/torn entry — **even a final partial entry** — is a hard failure;
no automatic truncation that could drop an acknowledged write.

After validation, the adapter streams each entry to the Atto actor as
`RECOVER` plus payload. The actor issues the recovered offset and stores
the record; the adapter checks it against the on-disk witness. TCP binds
only after replay completes.

| Crash point | Intended outcome |
| --- | --- |
| Before `PREPARE` | Nothing persisted; no ACK |
| After `PREPARE` but before complete fsync | May leave a torn tail; next start fails closed |
| After completed fsync but before `COMMIT` | Fully persisted entry replays; no ACK was issued |
| After `COMMIT`, before Kafka response | Replays; client may retry, so duplicates are possible |
| After Kafka success | Entry must replay or corruption must be reported |

The implementation deliberately does **not** support group commit,
`acks=all` (ISR), exactly-once/idempotent producers, torn-tail salvage,
cloud block devices with dishonest flush semantics, disk-loss survival,
or full Kafka data durability semantics.

## Reproducible gates

```bash
bash scripts/test-host-wire.sh
cargo test --offline --manifest-path rust/Cargo.toml
```

Java test-double IPC/disk and Rust read-only oracle evidence are **host-only**.

For the real actor, use a clean, exact compiler checkout and an isolated
absolute storage directory:

```bash
export ATTO_COMPILER_EXPECTED_HEAD="$(git -C "$COMPILER" rev-parse HEAD)"
bash scripts/run-atto-kafka-loopback.sh "$COMPILER" 19092 /tmp/atto-kafka-m2
```

The real-Atto durable guest gate is **NOT_EXECUTED** until a pinned
compiler-backed run passes restart, forced process kill and official
Kafka client verification. Do not replace the actor with a Java test double
to satisfy that gate.

## Atto vs Java performance

Run on the same host/JDK and same single-record Kafka 3.9.1 workload.
Both variants use the **identical TCP codec and ATK1 fsync-every-append**
adapter; only the actor subprocess differs.

```bash
export ATTO_COMPILER_EXPECTED_HEAD="$(git -C "$COMPILER" rev-parse HEAD)"
bash scripts/benchmark-atto-vs-java.sh "$COMPILER" 19092 128
```

Records/s for produce and end-to-end delivery, plus p50/p95/p99 ACK
latency, are printed as `KAFKA_PERF_JSON` records. Compare 128, 1,000,
then 10,000 on identical hardware once the bridge's full-snapshot fetch
path is replaced with bounded windowed reads. The current fetch path
scans the actor's entire log and is not production-efficient.

**JAVA_GUEST_DOUBLE is not Apache Kafka's Java broker**; it is a
like-for-like Java in-memory guest test stand-in behind the same bridge.
Neither its results nor a Rust oracle benchmark can be labeled
`ATTO_REAL_GUEST`. This benchmark does not compare to Apache Kafka server.

## Forced-kill integration gate

`bash scripts/test-durable-kill-restart.sh --java-double 19092 128`
executes two independent Kafka broker processes with the **same** disk
files, kills the first with SIGKILL, verifies 128 acknowledged binary
records after restart, appends eight new records and re-verifies 136.
The `--java-double` flag proves only the host adapter and fake mailbox.

For compiler-backed Atto, pin the exact compiler checkout and run:

```bash
bash scripts/test-durable-kill-restart.sh "$COMPILER" 19092 128
```

A real-Atto pass must show the exact repository and compiler SHAs plus
successful official Kafka client reads after SIGKILL; no prior host-only
result can substitute for it.
