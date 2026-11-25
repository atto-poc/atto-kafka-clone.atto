# M2 crash consistency: fsync acknowledgment watermark

STATUS: Experimental single-node actor + narrow Rust disk primitive. This
change does not certify power loss, hostile path replacement, full compiler
head, Atto native async I/O, replicated durability, or generation fencing.

## P0 correction

The previous segment-recovery algorithm could truncate the physically
incomplete last log entry without knowing whether its offset had already been
acknowledged after fsync. A shortened fsync-ACKed record could disappear.

The new append-only .acked ledger stores 24-byte frames:
- AKC1 format magic (4)
- committed next offset (u64 BE, 8)
- leader epoch (u64 BE, 8)
- CRC32C over the previous 20 bytes (u32 BE, 4)

With Ack::Fsync, the required sequence is:
1. Actor supplies offset and proposes PREPARED (no Kafka success).
2. Rust appends validated record with actor-issued offset and epoch.
3. Rust syncs the segment bytes and rebuilt/updated index.
4. Rust writes .acked checkpoint and calls sync_data on that ledger.
5. Only after all barriers succeed may Rust return SYNCED to the actor.
6. Actor COMMIT emits APPENDED, allowing Kafka acks=1 success.

All errors poison the in-memory Log, preventing additional acknowledgments.
An ambiguous crash may leave a fully durable but not-yet-ACKed record; such
records are recovered at their actual offsets. This is not idempotent producer
or exactly-once processing.

## Recovery and corruption rules

Recovery verifies monotonic CRC-covered checkpoints; malformed complete
checkpoint records, rollback or duplication are fatal. A physically incomplete
final checkpoint is truncated and synced, preserving earlier checkpoints.
Before any physically torn final segment entry may be truncated, recovery
requires that its starting offset be at or above the highest previously
acknowledged next offset. An acknowledged physically truncated record is
a fatal error and its bytes are left untouched for investigation.

Existing legacy segment directories lacking .acked are NOT automatically
migrated: opening them fails, requiring an explicit offline migration plan.
A new empty directory creates and fsyncs the ledger before accepting traffic.
The per-directory OS writer lease is still held by kafka_disk_primitive.
The total ledger is bounded to 16 MiB; no retention or compaction yet.

## Evidence required

Rust: cargo test --offline --manifest-path rust/Cargo.toml.
Java: existing host-only protocol and official-client gates.
Native Atto: run the unchanged real guest through fsync+SIGKILL+restart with
official Kafka Java clients on exact source blobs and a declared compiler
source scope. Use a new temporary funded CI carrier with a full Git-tree
mirror and no cross-organization secrets if source actions cannot execute.

Negative tests must prove that a modified fsync-ACKed segment blocks READY
and is never silently truncated, that corrupt/missing ledger cannot ACK,
and that unacknowledged torn tails remain repairable. A test using
Ack::Write does not imply a power-loss durability guarantee.
