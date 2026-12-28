# Bounded Kafka segment journal reference (Java host-only)

`bridge/KafkaSegmentJournal.java` is an independent **local filesystem oracle**,
not the native Atto actor's durable store, Kafka's actual log, or a runtime
implementation of `DurableStore`. It is deliberately not connected to the
Java TCP comparator's successful Produce acknowledgements.

## Storage and recovery contract

- A pre-existing local directory with mode 0700 and a cooperative OS file
  lock is required. Symlinks for the directory or journal entries are refused.
  This does not defend against malicious processes with directory access.
- `segment.log` starts with 8 bytes of magic. Each record is a bounded
  `big-endian u32 length | magic-2 batch | CRC32C(length+batch)`.
- `segment.meta` is a 20-byte checksummed manifest recording the last
  acknowledged journal offset. Writes fsync the WAL, fsync a fresh temporary
  manifest, atomically rename it, and fsync the parent directory before the
  oracle's append method returns success. On any I/O error, the writer is
  poisoned until a fresh verified reopen.
- Recovery validates the committed prefix **before** deleting any orphan
  temporary manifest or truncating unacknowledged tail bytes. Corruption or
  truncation of committed bytes fails closed.
- Bounds: 16 MiB journal, 64 KiB record, 4096 messages; only one uncompressed,
  non-transactional, non-idempotent Kafka magic-2 record per batch. On replay,
  offsets must be contiguous starting at zero.
- CI uses Java 21 on Linux local filesystem and tests recovery, tail discard,
  manifest collision/poisoning, corruption, truncation, lock exclusion and
  detached snapshot copies.

## What remains missing

Native `PartitionLeader` actor integration, borrow-checked disk-owned buffers,
cancellation-safe async fsync, per-partition epochs across restart, real
process `kill -9` crash injection, retention/segment rolling, producer
deduplication, ISR durability, official Kafka client verification and
Java/LLVM/.NET Atto backend parity. Those requirements are **NOT_EXECUTED**.

Run only the host tests with `bash scripts/test-host-wire.sh`.
