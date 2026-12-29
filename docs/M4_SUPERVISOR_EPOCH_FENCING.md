# M4 — Atto actor supervisor activation epoch and ATK3 fencing

## Implementation and authority

This is stacked on Rust ATK3 PR #17 (itself stacked on #14, #10, #9, #8). The
experimental single-partition, loopback-only Kafka broker preserves the true
Atto model: the Atto actor owns provisional offsets, sealed actor generation,
commit visibility and success ACK. Rust owns only physical I/O, checksums,
exclusive writer leases, and a validated derived position index.

Startup now follows:

1. A real Rust disk primitive acquires the partition's exclusive OS file lock,
   CRC-verifies and replays all ATK3 segments, and validates the append-only
   activation journal in the same OS-locked writer lock file (outside ATK3
   segment scanning). It replies `RECOVERED offset last_epoch`.
2. **The trusted Java supervisor**, never the Rust primitive, chooses
   `last_epoch + 1` and sends `ACTIVATE epoch`.
3. While still holding the writer lock, Rust appends a 16-byte `EPC1`,
   big-endian epoch, CRC32C activation record and `sync_all()`s it. Only then
   replies `ACTIVE epoch` and accepts any disk commands. A torn journal or
   corruption fails closed: never silently rewind or discard an activation.
4. Java sends `EPOCH_BIND epoch` to the real Atto actor, which stores the
   **opaque generation token in actor-private state** before it receives
   RESTORE/SEAL. The actor rejects generation rebinding. It does not rely on
   host-supplied offsets.
5. On append, the Atto actor returns `offset, bound_generation, PREPARED`;
   Java validates its generation/offset witness, sends an `APPEND offset epoch`
   request to Rust, and accepts only a `SYNCED offset epoch` receipt.
   Only then does Java issue `COMMIT epoch` as trusted actor ingress.
   The actor rejects a stale commit generation without incrementing its
   watermark. Client ACK follows the exact actor `APPENDED` response.
6. READ/WATERMARK commands and responses also carry the exact active epoch.
   The Rust worker rejects stale/future generation, double activation,
   unactivated disk commands and concurrent writer ownership.

A stale or canceled worker cannot acquire the new writer lock concurrently;
after a crash the new activation journal entry fences its prior epoch. A
properly fsynced but unacknowledged batch may replay and duplicate on client
retry (at-least-once ambiguity), which is not Kafka exactly-once semantics.

### Security and durability limits

This is **single-host, trusted-supervisor** fencing, not a network consensus
or cryptographically signed supervisor lease. The Java supervisor and its
disk/actor child processes must be isolated from hostile local principals.
The OS lock is process-scoped and the epoch journal is on the same filesystem
as the durable log. A torn write to the journal causes fail-closed startup,
not automatic repair. Failure after journal fsync and before ACTIVE may skip
an epoch, but never reuse it. Max signed actor epoch is 2,147,483,647 and the
bounded journal allows up to one million activation entries; exhaustion
requires an explicit reviewed migration. NativeAOT, full compiler-tree
certification, multi-node epochs, real kernel ENOSPC/power loss, and
revocation during a physically blocked kernel fsync are still outstanding.

### Executed evidence required

- Exact-head Rust unit/process tests: no append/read/watermark before
  activation, stale/future epochs denied, concurrent second writer rejected,
  new epoch after SIGKILL, forged/torn journal preserved and boot refused.
- Exact-head Java protocol tests: same real Rust storage, Java actor double
  clearly labeled HOST_ONLY, no ACK after faults, new epoch per generation.
- A funded carrier running the actual compiled Atto actor on JDK25, with
  exact source Git blob matches, positive activation transcript, negative
  stale COMMIT transcript, eleven Rust/Atto fault boundaries, 10,000-record
  SIGKILL/replay and another 1,000 records.
- Partial 362-source compiler carrier must remain labeled PARTIAL; never
  claim full exact compiler tree. Independent reviewer must approve.
