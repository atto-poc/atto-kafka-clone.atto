# Kafka Fetch hot path: fenced range IPC (experimental)

## Bottleneck observed in the M6 source

The durable Kafka TCP Fetch path previously called `Disk.read(offset)` once for
each record, up to **128 request/response flushes per Fetch**. Each command caused
the Rust helper to call `Log.read_from(offset, 1, 65536)`, rediscover the segment,
open the segment file, and validate one Kafka batch. This remains a broker with a
**native Atto partition actor**, not a Java-owned log: Java verifies Atto's
WATERMARK and Rust executes only fenced storage reads.

The new `READ_RANGE <activation-token> <start-offset> <count> <byte-budget>`
requests at most 128 batches and 8 MiB. The Rust log checks the activation token,
validates every requested record before output, and returns one bounded,
flush-once frame group:

- `RANGE <activation-token> <count>`
- exactly `count` lines of `BATCH <activation-token> <hex>`
- `END_RANGE <activation-token>`

Java independently verifies the exact token, count, byte cap, contiguous
actor-offset sequence, one-record Kafka batch structure and Kafka CRCs.
Malformed data, missing termination or stale authorization close the helper.
A Fetch can never expand beyond Atto's actor-issued WATERMARK, and its
visible high watermark still comes from the actor, not the Rust helper.

The separate native Atto guest APPEND, BIND and supervised COMMIT paths
also send their existing two command lines with **one pipe flush**, without
changing actor mailbox messages, offset allocation or ACK ordering.

## What this does not change

- Every Produce with `acks=1` still requires the Rust write, relevant
  filesystem sync barriers, a matching physical `SYNCED` receipt, and an
  actor-controlled COMMIT/APPENDED receipt. No speculative or group ACKs.
- The runtime's physical I/O loans, stale-generation checks and queued
  COMMIT dispatch fences stay in place.
- The current Java and Rust subprocess text IPC is a development bridge.
  Moving to native Atto `Bytes` and async socket/file APIs is a separate
  follow-on; no Java Kafka log or host actor replacement is introduced.
- This is not proof of higher end-to-end throughput until an exact-compiler,
  real-Atto before/after comparison is executed. This change principally
  targets Fetch, **not** fsync-limited sequential Produce.

## Executable evidence and benchmarks

1. Regression: `cargo test --offline --manifest-path rust/Cargo.toml`.
   This verifies range equality with individual reads, tight budgets, empty
   ranges, recovery after process kill and rejection of stale/oversize requests.
2. Optional **host-only** storage IPC benchmark:
   `cargo test --offline --release --manifest-path rust/Cargo.toml
   --test disk_primitive_ipc benchmark_single_record_vs_fenced_range_fetch
   -- --ignored --nocapture`.
   It prints `HOST_ONLY_KAFKA_FETCH_IPC_BENCH` with the same dataset and
   process, 128 records × 16 reads per case. This is not native Atto evidence;
   report hardware, file system, toolchain and exact Git SHA with each sample.
3. Broker interoperability: run
   `scripts/test-official-kafka-clients-durable-host.sh` for host-only
   Kafka Java producer/consumer ↔ real Rust durability ↔ test-double actor.
4. Real guest: with an exact pinned compiler tree and the complete M6
   dependencies, run `scripts/test-official-kafka-clients-durable-atto.sh
   /absolute/oreslang-source.java 19092 10000 1000` and capture the
   actual Atto guest/compile receipts and the same official Kafka client's
   production/consumption behavior. Repeat the same source, payload size,
   record count, partitions, fsync policy, Java/GraalVM mode and hardware
   against the unmodified M6 commit
   `da9752312c407d37d5a58c912b5ffafbd38704d3`.

For the full real-guest benchmark, record Produce messages/s, Fetch messages/s,
MiB/s, p50/p95/p99 response latencies, allocated bytes per message, syscalls
per Fetch, CPU, RSS, and startup/warmup. Keep both optimized and baseline runs
on the same compiler exact SHA; reject any interpreter-fallback benchmark as
an optimizing-runtime result. Tests must still verify offsets, binary contents,
10k/SIGKILL/recovery, fsync ACK discipline and physical generation fencing.

**Status:** implementation branch; throughput gain unmeasured until the
listed benchmarks run. Do not infer a percentage from IPC call-count reduction.
