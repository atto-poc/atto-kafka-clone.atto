# Bounded raw Bytes range IPC for experimental Kafka (M7)

## Performance bottleneck and scope

The durable Kafka Fetch path originally made one Rust disk-IPC round trip per
record, then switched to the fenced `READ_RANGE` text protocol in Kafka PR
#28. That protocol still **hex-encoded every Kafka batch**, doubled the
wire payload, and decoded every byte into a Java String before parsing a byte
array. These costs matter especially for 1 KiB to 64 KiB record payloads.

This change introduces **READ_RANGE_BIN** for the existing Java/Rust host
storage bridge while keeping text `READ_RANGE` available to old clients and
independent compatibility tests. The protocol does not replace Kafka TCP
framing and does not move any Atto actor-owned offset/ACK state into Java.

### Wire envelope

Client (ASCII command + LF):

```
READ_RANGE_BIN <activation_token> <first_offset> <max_records> <byte_budget>
```

Server (one flush after collecting and verifying the bounded range):

- ASCII header: `RANGE_BIN <same_activation_token> <count>\n`
- Exactly `count` consecutive binary frames:
  - Four-byte **unsigned big-endian** record length, in the closed interval
    `[61, 65536]` bytes
  - Exactly that many unmodified Kafka magic-2 batch bytes
- ASCII terminator: `END_RANGE_BIN <same_activation_token>\n`

No delimiter is inserted after each binary record. The caller must consume
exactly the advertised payload length before parsing the next prefix. The
Java bridge **uses one BufferedInputStream for text lines and binary frames**
to prevent read-ahead desynchronization, rejects premature EOF or malformed
lengths, and fails closed by killing the storage helper.

### Strict boundaries

- Rust refuses stale token, `max_records > 128`, `byte_budget > 8 MiB`,
  invalid offsets, corrupt CRC32C and unsafe storage metadata.
- `Log::read_from` verifies every requested batch **before writing any
  response header**, so checksums and offset sequence cannot be skipped.
- Java independently validates canonical count, token, byte budget,
  maximum batch size, contiguous actor-issued base offset, one-record
  batch structure and Kafka record CRC.
- An actor-authorized watermark still bounds Fetch. Rust does not create
  Kafka offsets, authorize COMMIT or issue ACKs.
- `acks=1` still requires physical segment and acknowledgment-ledger fsync
  plus generation-matched receipt before actor COMMIT.
- The ASCII `READ_RANGE` and `READ` commands remain present for
  compatibility; only the Kafka bridge fast path prefers binary.

## Repeatable tests

```sh
cargo test --offline --manifest-path rust/Cargo.toml
bash scripts/test-host-wire.sh
bash scripts/test-official-kafka-clients-durable-host.sh
cargo test --offline --release --manifest-path rust/Cargo.toml \
  --test disk_primitive_ipc benchmark_single_record_vs_fenced_range_fetch \
  -- --ignored --nocapture
```

The Rust regression proves hex and raw binary responses contain the exact
same Kafka batches over 8-record ranges, narrow byte budgets, empty ranges
and process SIGKILL/restart. Negative tests enforce token and quota fencing.
The official Java client durability-host gate exercises the actual Java/Rust
adapter and verifies byte-exact key, value and headers through recovery.

The opt-in `HOST_ONLY_KAFKA_FETCH_BYTES_BENCH` compares the existing
hex-range and new binary-range requests using 128 prepopulated batches
repeated 16 times in one Rust test process. Capture exact source SHA,
toolchain, hardware and filesystem; values are **host-only IPC** and do
not establish real Atto execution or full Kafka broker throughput.

## Required next compiler steps

Java/GraalVM and LLVM must both execute the same **native Atto**
byte-oriented actor state machine, with typed owned `Bytes` mailboxes,
asynchronous file/socket channels, a generation-bound fsync receipt,
actor-only high watermark and actual Kafka TCP clients. Current LLVM
native source supports only the restricted i64 actor canary in PR #1707.
Do not label this new host binary protocol as LLVM Kafka broker parity.
