# M3 fault-boundary hardening — Kafka actor durability

This PR is stacked on M2.1 PR #13. The public-facing Kafka service remains
loopback-only and experimental, not production-ready.

## Disk is only a physical adapter — actor owns offset/visibility

The existing Atto `PREPARE → host fsync → Atto COMMIT` two-phase pipeline is
unchanged. The Java adapter never allocates offsets or owns the record index.
A reserved offset can be committed **at most once** within a live actor
generation; recovery first validates disk checksum/continuity and replays the
complete physical segment into a fresh Atto actor. The filesystem exclusive
lease must not be released until in-flight physical writes quiesce.

No exactly-once *end-to-end Kafka producer semantics* are claimed:
an append durable on disk, but not acknowledged (e.g. kill after fsync),
is replayed and can be duplicated by a retry without producer IDs and
idempotent producer fencing. We deliberately do **not** silently truncate
an uncertain tail or invent ACKs.

## Deterministic failure boundaries

Tests inject faults solely through a **package-private Java constructor
callback**. Public bridge entrypoints pass a no-op callback. No CLI argument,
environment variable or JVM property can arm fault injection on a service.

| Fault boundary | Acknowledgment | Recovery |
|---|---|---|
| After Atto PREPARE | none | empty log; new actor starts offset zero |
| Before physical write | none | empty log; new actor starts offset zero |
| After physical header only | none | torn tail: fail closed; no listener |
| After complete write, before fsync | none | well-formed bytes may be visible after orderly close; NOT a power-loss durability guarantee |
| After fsync returns | none | record must replay; next offset 1 |
| Before Atto COMMIT | none | record must replay; next offset 1 |
| After Atto COMMIT but before host ACK | none | record must replay; next offset 1 |

The production `PartitionDiskLog` is poisoned on any in-flight write error;
it refuses another append until a fresh process performs full scan/recovery.
Neither a positive fsync nor a normal OS close is simulated by the Rust oracle.
Rust independently validates ATK1 headers, offset continuity across segments,
outer CRC32C, nested Kafka magic-2 CRC and all nonempty torn cuts.

The host Java test also holds the physical writer at a latch, proves that
a second process cannot obtain the lease, then releases the latch and confirms
only the original ordered writer can commit. This tests lease exclusion and
quiescence with actual Java executor tasks; production still needs injected
kernel I/O faults, power-loss testing and multi-process fencing.

## Evidence required before review/merge

- Exact-head Java CI with at least seven injected fault phases, physical
  write latch, byte-for-byte recovered records and negative client behavior.
- Independent Rust oracle actual executed tests on the same PR head.
- Private exact-blob mirror into a compiled **real Atto guest** using JDK 25
  and seven same fault phases. The carrier must state its exact source subset
  and commit SHA, and not claim full compiler-tree certification.
- Approved independent review, then stack merges #8 → #9 → #12 → #13 → #14
  with changed-base reruns.

Not tested: real power loss/flush cache semantics, kernel ENOSPC, true
NativeAOT, multiple partitions/brokers, KRaft, ISR, idempotent producers,
TLS/ACL, public ports, or full exact-source compiler backend parity.
