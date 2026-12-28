# Evidence and conformance ledger

## Evidence classes

- **HOST_ONLY**: Java Kafka wire tests. Proves *only* boundary parsing and checksums; cannot imply any Atto guest execution.
- **GUEST**: exact `.atto` blob executes in a pinned real Atto compiler on a CI runner with nonzero steps; compare stdout/exit status.
- **BROKER**: unmodified Kafka clients talk to Atto-owned partition state over TCP.
- **DURABLE**: crash-restart/fsync experiments against actual disk, including torn tails and corruption.
- **CLUSTER**: fault-injection controller quorum + ISR leader election and fencing.
- **COMPAT**: explicit Kafka API key/version matrix; no unsupported API may silently succeed.

Each CI receipt must specify source SHA, compiler SHA, actor fixture blob,
runner attempt, actual jobs/steps, backend, assertions and failure classification.
`steps=[]` / `steps=null` / `runner_id=0` = NOT_EXECUTED runner admission failure.

## Minimal Kafka API plan

| API | Key | Starting range | Gate |
|---|---:|---|---|
| ApiVersions | 18 | v0, v3, v4 | host protocol tests |
| Metadata | 3 | v0, v1 | host protocol tests |
| Produce | 0 | v3 | broker/durable |
| Fetch | 1 | v4 | broker/durable |
| ListOffsets | 2 | v1 | broker |
| FindCoordinator | 10 | version-pinned | groups |
| JoinGroup, SyncGroup, Heartbeat, LeaveGroup | 11,14,12,13 | version-pinned | groups |
| OffsetCommit, OffsetFetch | 8,9 | version-pinned | groups |
| InitProducerId, EndTxn, AddPartitionsToTxn | 22,26,24 | version-pinned | transactions |

The table is a development target, not a declaration of supported API versions.

## Required negative tests

Oversize/negative frame, truncated frame, malformed UTF-8, non-canonical varint,
out-of-order/duplicate tags, magic-2 CRC mismatch, inconsistent batchLength,
bad record count, overflow, unrecognized compression, invalid leader epoch, torn log,
duplicate producer sequence, stale generation, expired auth, mailbox overflow,
controller quorum loss, unsafe ISR ack, actor stack overflow.

## First interoperability acceptance

1. Native Atto guest executes a mailbox append/read under real compiler.
2. Narrow TCP adapter parses Kafka ApiVersions and Metadata without storing records.
3. Produce and Fetch operate on Atto-owned partition state and real magic-2 record batches.
4. Close/restart actor+broker; records remain byte-identical after fsync.
5. Use standard Kafka producer and consumer clients to verify topic, offset, and bytes.

Each step must have independently executed evidence. Currently no step is claimed complete.
