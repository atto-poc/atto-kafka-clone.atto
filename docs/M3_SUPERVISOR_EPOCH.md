# M3: durable single-node supervisor-generation fencing

Status: Experimental, single-node, loopback-only Atto Kafka. The broker
actor exclusively owns Kafka offsets and commit authority. The Rust host
process exposes a narrow durable epoch/file capability and maintains an
exclusive OS writer lock. No production or distributed consensus claim.

## Admission before READY

The disk helper opens and authenticates the Kafka log and its fsynced
acknowledgment watermark, then validates the supervisor epoch ledger.
RECOVERED next log_epoch is not actor admission.

The trusted bridge requests FENCE with a 128-bit random activation token.
The helper appends the next monotonically increasing generation, fsyncs
the ledger, and only then returns FENCED token generation. The bridge
binds the Atto actor to token:generation before SEAL, and compares the
actor-owned watermark to the recovered storage tail before TCP admission.

Atto COMMIT requires equality with the bound authority string. The Rust
helper checks both the activation token and persisted numeric generation
for APPEND. SYNCED token generation offset is returned only after segment,
index and ACK-ledger durability barriers. Java never allocates Kafka offsets.

Every admitted activation consumes one new generation, even when the prior
actor produced no records. Invalid or ambiguous storage admission fails
closed and requires recovery.

## Format: private .supervisor_epoch partition file

Each frame is 16 bytes, big-endian: EPS1 magic (4), monotonically increasing
u64 generation (8), CRC32C over the first 12 bytes (4). A newly initialized
partition contains a checksummed generation-zero anchor and durable
directory sync. Each activation appends one more frame and sync_data.
Bounded to 16 MiB.

Recovery rejects complete CRC corruption, partial frames, missing genesis,
duplicate/rollback/gap, symlinks, and ledger epochs below the authenticated
log epoch. No automatic repair/truncation. A missing epoch file when any
existing partition metadata predated this recovery must fail, even if
no Kafka records exist. Pre-M3 data directories need explicit offline
migration; no automatic generation reset.

Security boundary: the Java bridge is the currently trusted single-node
supervisor host adapter, NOT an independently authenticated actor supervisor.
This design cannot detect a malicious rollback of every partition file or
deletion/replacement of the entire partition directory. Dirfd/permission
hardening, trusted monotonic fencing, and actual supervisor issuance remain
production gates.

## Mandatory test evidence

Rust: cargo test --offline --manifest-path rust/Cargo.toml.
Negative tests cover idle restart 1->2->3, stale numeric epochs with a
valid token, missing/torn/corrupt/duplicate ledger, symlink rejection,
and fsync failures returning no false ACK.

Real Atto: bash scripts/test-official-kafka-clients-durable-atto.sh
/absolute/pinned-compiler 19092 1000 1000. The first actor activation
has no records; the second fsync-acks Kafka records; SIGKILL/restart creates
the third generation and recovers all records, then continues offsets.
The separate negative compiled Atto fixture binds generation 41 and rejects
COMMIT from generation 40 while using the same 128-bit token.

Cross-org tests mirror the complete exact Kafka Git tree and verify source
tree identity in a funded test repo using its own token only. A partial
compiler carrier is always labeled partial, never complete compiler proof.

Remaining gates: full upstream Java compiler HEAD/tree, accepted namespace
declare actor/private external mtd/critical sealed state, native Atto async
file primitives, runtime-owned supervisor epoch, racing supervisors,
hardware power-loss tests, filesystem path protection, distributed
replication and production TLS/auth/operations.
