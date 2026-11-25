# M2: Actor-mediated fsync storage and restart gate

STATUS: Experimental, single-node, loopback only. No production security or
NativeAOT certification. The Rust helper and Java bridge have executed through
a Java TEST-ONLY actor double. Real Atto guest execution must be separately
proven against a pinned compiler tree; no host-only pass substitutes for it.

## Offset and fsync authority

The dedicated real Atto fixture at guest/kafka_partition_durable_stdio.atto
owns offset allocation, append visibility and the commit response. The bridge
does not keep a Java log or allocate offsets.

- Rust kafka_disk_primitive obtains an OS-backed exclusive writer lease,
  validates the ATK3 envelope/Kafka CRC32C, segment ordering, offset continuity
  and rebuilds derived index files. It announces RECOVERED next epoch.
- Before binding TCP, the Atto guest announces BOOTSTRAP. The bridge replays
  compact RESTORE_1000/100/10/1 tokens, sends SEAL and requires SEALED + READY
  plus a WATERMARK exactly matching disk recovery.
- Produce forwards a batch to Atto. The actor prints its tentative offset
  and PREPARED, without increasing committed next_offset.
- The host adapter stamps the actor-issued Kafka baseOffset, which sits outside
  the magic-2 CRC region. Rust writes the batch and index and completes fsync.
  Only an exact SYNCED offset permits a COMMIT message to reach the actor.
- The actor increments its next_offset and sends APPENDED; only then may
  Kafka acks=1 succeed. A disk failure, invalid receipt or timeout fails
  closed and must not produce a Kafka success response.
- Fetch checks the actor-issued WATERMARK and returns bounded Rust disk reads,
  never the full ephemeral array. Per-fetch cap: 128 batches and 8 MiB.

A crash after fsync but before COMMIT may leave a valid unacknowledged batch.
Recovery includes it and resumes at its next offset. This is correct at-least-
once ambiguous-ack behavior, not exactly-once or idempotent Produce support.

## Constraints that still block production

- The Rust helper is a narrow blocking host syscall process, NOT a native
  Atto async file API. Guest compilation and execution must be certified.
- The single-node leader epoch is fixed at zero. Runtime generation fencing
  and external supervisor lifecycle remain outstanding.
- Only a trusted/private filesystem parent is supported. Openat/dirfd style
  TOCTOU safety, filesystem permission enforcement and power-cut fault
  injection are not yet certified.
- Writer lease is OS-backed and prevents two simultaneous live helpers, but
  it cannot defend against hostile actors controlling the parent directory.
- One topic and partition; no KRaft, ISR, retention, compaction, group commits,
  transactions, authorization, TLS or public binding.
- Historical compiler-carrier guest syntax is legacy. New contextual
  external mtd init/receive and sealed actor state syntax need compiler proof.

## Test boundaries

- Rust: cargo test --offline --manifest-path rust/Cargo.toml.
- Java host protocol: bash scripts/test-host-wire.sh.
- Real Rust helper + Java actor TEST DOUBLE:
  bash scripts/test-official-kafka-clients-durable-host.sh.
- Real compiled Atto actor + genuine Kafka 3.9 clients + forced restart:
  export ATTO_COMPILER_EXPECTED_HEAD=<exact compiler HEAD>;
  bash scripts/test-official-kafka-clients-durable-atto.sh /compiler/checkout.

The last command must execute actual nonzero CI steps and report both Kafka
source blob identity and compiler source scope. A private 362-blob compiler
mirror is only PARTIAL_COMPILER_SOURCE evidence. No Python tests.
