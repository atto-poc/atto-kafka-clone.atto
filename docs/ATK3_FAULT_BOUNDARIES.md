# ATK3 Rust storage fault-boundary hardening

**Scope:** ATK3 (Rust physical filesystem primitive), not the ATK1 Java log
from PR #15. This PR is stacked directly on ATK3 PR #14, which depends on
PR #10; do not merge conflicting ATK1 and ATK3 storage implementations blindly.

## Correctness change

The ATK3 recovery scanner previously truncated partial final headers and
payloads. That cannot be proven safe: after a crash, incomplete bytes might
belong to a write whose ACK state is unknown. **Recovery now fails closed,
preserving the exact bytes and refusing listener startup.** Operators must
perform explicit separately-reviewed recovery/repair rather than allowing
silent log truncation or invented offsets. Derived indexes remain rebuildable
from CRC-validated log entries, never authorities for records/offsets.

The real Atto actor remains sole owner of tentative offset reservation,
visible commit, and outbound acknowledgment. Rust owns only physical syscalls,
checksums, segment position indexes, and a per-partition OS writer lease.

## Deterministic test-only injection

The Rust library appends by calling a private function with a no-op hook.
An alternative `append_fault_injected` is compiled only with Cargo
`fault-injection` feature and is inaccessible to normal production binaries.
The optional `ATTO_KAFKA_TEST_FAULT` environment variable is read only by
that explicitly feature-gated test binary; normal production CLI has no
fault flags or environment hooks.

Eight physical cut points: before/after rotation; before write; after
header write; after complete payload write; after logfile fsync; after
index write; and after index fsync. Three actor-side cut points are injected
via a package-private bridge constructor: after Atto PREPARE, before Atto
COMMIT, and after Atto COMMIT but before the host returns ACK.

The Java test harness invokes the **real Rust primitive**, **real bridge
guest IPC**, and either a clearly labeled Java actor double (source repo CI)
or real compiled `.atto` actor (private compiler carrier). It requires:
no positive ACK on any injected failure, startup denial on torn header,
byte-identical replay on complete records, correct monotonic offsets,
and an exclusive writer lease that cannot be stolen by a second process.

| Boundary | Outcome after process restart |
| --- | --- |
| After PREPARE, before rotation/write | Replay 0; next actor offset 0 |
| After rotation, before write | Empty valid new segment, replay 0 |
| After complete header only | Fail closed; preserve uncertain tail |
| After full payload but before fsync | Full bytes *may* be visible on orderly close; NOT a power-loss guarantee |
| After log fsync or index write/fsync | Replay one complete valid record, no ACK was sent |
| After fsync but before Atto COMMIT | Replay one complete record, no ACK |
| After Atto COMMIT but before host ACK | Replay one complete record, no ACK |

The Rust integration tests separately exercise actual child processes,
SIGKILL, OS lease exclusion, damaged indexes, rotation failure, forged
offsets and cross-segment continuity. A failure poisons the active Log
instance; a new actor and verified recovery are required before another
append. The test proves *at-least-once ambiguity*, not Kafka exactly-once
producer semantics: retrying an unacknowledged but fsynced message can
duplicate data without producer ID + sequence fencing.

## Evidence gates

- Exact-head source CI with Rust `cargo test --features fault-injection`
  and the Java host-only actor double + real Rust primitive.
- A separate JDK25 **real Atto** carrier run with exact Kafka Git blob
  identities. A partial 362-source compiler carrier must be labeled
  partial; it is not full compiler-tree certification.
- Retain the official Kafka-client real actor SIGKILL/10k replay gate.
- Independent approval before merge; merge stack #8 → #9 → #10 → #14
  → this PR only after resolving the competing ATK1 path.

## Remaining work

The feature hook is a deterministic simulated `io::Error` on a real
filesystem operation boundary, **not** kernel-level ENOSPC, power
removal or forced process death during an actively blocked fsync.
True asynchronous Atto disk tasks, supervisor epoch/generation fencing,
strict production filesystem permissions, full compiler exact tree,
NativeAOT/five-backend parity, replication/ISR, idempotency, auth/TLS,
and end-to-end exactly-once remain unsupported.
