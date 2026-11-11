# M2 segmented log: recovery oracle and Atto contract

STATUS: Rust storage oracle implemented for host-only testing. Atto-owned durable
storage, process-kill recovery, real Kafka-client durability and replication are
NOT_IMPLEMENTED / NOT_EXECUTED. Do not equate Rust passing with Atto passing.

## Format, ordering and recovery

The test oracle stores a partition in a trusted directory. Log segments are
named by twenty-digit decimal actor-assigned base offsets. An entry is:

- ATK3 magic: four bytes
- actor-supplied Kafka offset: u64 big endian
- actor-supplied leader epoch: u64 big endian
- magic-2 batch length: u32 big endian
- header CRC32C of the preceding 24 header bytes: u32 big endian
- envelope CRC32C: u32 big endian
- Kafka magic-2 record batch, preserving binary values, keys and headers.

Header CRC32C authenticates the first 24 bytes before a length is used for
incomplete-tail classification. Envelope CRC32C includes the first 28 header
bytes and the complete batch. A corrupted length must never authorize
truncation of an otherwise complete acknowledged record.
The inner Kafka CRC32C and record layout are independently validated.

An index file is a derived, 16-byte-per-entry (offset, byte position) cache,
never an offset authority. Startup scans actual log contents, checks strictly
contiguous offsets, monotonic epochs, the header, envelope, and Kafka CRCs, quotas, file and segment
ordering, and atomically rebuilds indexes with directory fsync. The only
automatic repair is physically INCOMPLETE final-segment header or payload.
Full-length corrupted records, invalid length fields, gaps, non-final torn
segments and unsafe file types cause explicit refusal to open.

Ack::Fsync synchronizes the log and index before reporting success; creation
and rotation synchronize the containing directory. Ack::Write is an OS
write admission only, not a power-loss durability promise. Any ambiguous
write/fsync error poisons the live object: no further acks until a fresh
recovery/open. An error or lost reply does not imply the append was rolled
back; the log may contain a complete, not-acknowledged tail.

## Required Atto integration: no Java or Rust ownership substitution

The sole partition actor owns offset allocation, append admission order,
high-watermark/visibility, actor generation, and acknowledgments. On activation,
it must recover first, then initialize actor state from the recovered next
offset and epoch. A narrow async file capability receives a move-owned
immutable record and an actor-assigned offset and epoch OUTSIDE any critical
state loan. It returns a completion receipt to that live actor generation only.
The actor validates generation and fsync policy before acking the Kafka client.
No host adapter may fabricate offsets, rewrite durable acknowledgment status,
or hold a Java-owned record store.

Unresolved production requirements: exclusive OS-backed cross-process writer
lease and generation fencing; dirfd/openat or equivalent symlink/TOCTOU-safe
filesystem access; trusted-directory permissions; disk-fault and power-kill
testing; truly asynchronous Atto file I/O; cancellation-safe in-flight write
accounting; durable ActorMail/activation replay; bounded fetch/retention and
official Kafka client kill/restart integration at pinned exact compiler HEAD.

The present Rust reference does NOT enforce an exclusive cross-process lease.
Do not share its directory between live writers or expose it to untrusted users.

## Executable checks

Run cargo test --offline --manifest-path rust/Cargo.toml.
All new tests are Rust std-only. No Python tests or host-only stand-in may
be used as evidence for native Atto durability.
