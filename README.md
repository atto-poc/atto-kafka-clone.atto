# Atto Kafka Clone

An AttoLang-first implementation of a Kafka-compatible partitioned event log, developed **entirely in this repository**.

## Verified status

**EXPERIMENTAL / NOT A KAFKA REPLACEMENT.** This repository is being implemented in stages. Documentation and `.atto` source contracts are **not** evidence of native compilation, network interoperability, durable writes, or distributed consensus. Host-only protocol tests do not count as Atto guest execution. No conformance, throughput, replication, or exactly-once guarantees may be claimed without executed evidence at a pinned source/compiler SHA.

| Gate | Status |
| --- | --- |
| Atto actor partition smoke | **EXECUTED_PASS**: 4 Java/GraalVM JUnit tests, [private CI #43102868051](https://github.com/zed-pkg-test/formal-methods-cross-check/actions/runs/43102868051), audited 362-blob compiler subset |
| Kafka TCP wire parser | HOST_ONLY_EXECUTED_PASS; see hardening audit receipts |
| Atto-owned durable log + fsync | NOT_IMPLEMENTED |
| Official Kafka Java producer/consumer via host-only test double | HOST_ONLY_EXECUTED_PASS: 128 records at e93707e7 (not a real Atto guest) |
| Official Kafka producer/consumer via REAL Atto actor | **EXECUTED_PASS**: 128-record acceptance [CI #43103540428](https://github.com/zed-pkg-test/formal-methods-cross-check/actions/runs/43103540428) and **1,000-record stress PASS** [CI #43104031670](https://github.com/zed-pkg-test/formal-methods-cross-check/actions/runs/43104031670), with exact binary keys/values/headers; NOT full compiler-tree certified |
| KRaft metadata quorum | NOT_IMPLEMENTED |
| Replica ISR/leader fencing | NOT_IMPLEMENTED |
| Transactions/security/compaction | NOT_IMPLEMENTED |
| Tip-of-spec Atto broker in `src/` (2026-12-26) | **TARGET_SOURCE / NOT_EXECUTED**: see [docs/TIP_CONSTRUCTS.md](docs/TIP_CONSTRUCTS.md) |

### Tip-of-spec source (TARGET SOURCE)

`src/` holds a full broker written against the tip of [atto-spec](https://github.com/atto-lang/atto-spec) (`79303cef`). It includes TARGET constructs no compiler accepts yet:
- magic-2 record batches and Kafka framing decoded with `packet {}` patterns;
- a pure partition log;
- a `serial actor` partition leader (prepare, durable append, commit, acks 0/1/-1, epoch fencing) and a follower;
- group, transaction and KRaft coordinators;
- a connection actor that pipelines requests but writes responses in order.

It is **not** evidence of execution. The EXECUTED_PASS rows above are for `guest/`, which is unchanged. `src/partition/stdio_bridge.atto` is the tip twin of the executed stdio guest, and `tests/scenarios/kafka_tip_self_test.atto` replays that guest's own transcript.

## Architecture

- **AttoLang actors own the state** for partitions, connections, replica fetchers, group coordination and metadata controllers.
- One logical writer per partition; immutable record buffers use explicit owned moves or borrow-checked shared handles.
- Kafka partition leaders and followers are distinct from the Raft quorum that manages KRaft metadata.
- Network framing and file syscalls may initially use narrow host-only adapters until Atto native capabilities execute. **No host-side partition state or fake successful acks.**
- Actor mailbox quotas, non-reentrancy across suspension, generation fencing and cancellation-safe recovery are mandatory.
- All code, tests, docs, CI scripts, demos and deploy manifests live in this repository.

See `docs/ARCHITECTURE.md`, `docs/CONFORMANCE.md` and `docs/ROADMAP.md`.

## Run the executed host-only protocol tests

`bash scripts/test-host-wire.sh` (JDK 21+) compiles the strict Kafka wire codec, 40+ adversarial assertions, deterministic fuzz and a real loopback ApiVersions TCP handshake. The probe is **not a Kafka broker** and never acknowledges Produce/Fetch. Optional manual invocation: compile bridge sources with `javac --release 21`, then run `KafkaProtocolProbe 19092` on loopback.

## Java + Rust hardening tests

`bash scripts/test-host-wire.sh` (JDK 21+) executes strict Java
Kafka protocol, real loopback socket, and test-only stand-in guest transport
negative tests. No host-only test is evidence of actual Atto actor execution.

`cargo test --offline --manifest-path rust/Cargo.toml` (Rust 1.85+) runs
dependency-free independent CRC32C and magic-2 record validation using a
shared golden Kafka binary fixture.

See [2026-11-11 hardening audit](docs/HARDENING_AUDIT_2026-11-11.md)
for exact-source evidence, security fixes, remaining known blockers,
and a clear separation between test-only Java guest doubles and real AttoLang.

## Run a real Atto actor guest (requires compiler checkout)

`bash scripts/run-atto-actor-smoke.sh /absolute/oreslang-source.java`

The script requires a **built** Java/GraalVM compiler and conformance classpath from that checkout. It compiles the trusted guest launcher, runs `guest/partition_actor_smoke.atto` and diffs against its expected stdout. A compiler failure remains a failure; no mock guest is used. Real compiler-backed actor execution passed in the linked private CI carrier; this local checkout script still requires its own exact-head execution receipt.

## Safety

Development endpoints must bind `127.0.0.1` only. No public listener until TLS, authentication, authorization, quotas and failure handling are implemented and tested.

## Standalone Java comparator (NOT an Atto adapter)

`bash scripts/test-host-wire.sh` now also compiles and runs `KafkaJavaReferenceServerTest`, exercising a real independent Java Kafka TCP endpoint for a deliberately narrow single-node/one-partition subset: ApiVersions v0-v3, Metadata v0, Produce v3, Fetch v4, and ListOffsets v1. It uses the bounded `KafkaPartitionReference` with atomic watermark/snapshot, batch CRC checks and copy-on-append/fetch. The CLI is `java -cp <compiled-classes> KafkaJavaReferenceServer 19092` and binds only to 127.0.0.1.

This reference is **volatile and unauthenticated**: no WAL/fsync, groups, transactions, idempotence, replication, or Kafka compatibility certification. Unlike the host transport for the Atto guest, this clearly labeled comparator owns a Java-only partition and **never** calls Atto. It must not be mistaken for a completed Atto implementation.

## References

- Apache Kafka protocol: https://kafka.apache.org/protocol.html
- Kafka record batch format: https://apache.googlesource.com/kafka/+/HEAD/docs/implementation/message-format.md

Apache Kafka is a trademark of the Apache Software Foundation. This is an independent compatibility project.

## Real guest admission and pinning

The authoritative compiler-backed Java JUnit test lives in
`tests/compiler/AttoKafkaCompilerGuestCanaryTest.java`; see
[real-guest admission](docs/REAL_ATTO_JAVA_GUEST_GATE.md).
The real broker preflight requires a **clean, exact pinned compiler SHA** and
rebuilds that compiler from source; it does not accept stale `target/classes`.

```bash
compiler=/absolute/path/to/oreslang-source.java
export ATTO_COMPILER_EXPECTED_HEAD="$(git -C "$compiler" rev-parse HEAD)"
bash scripts/test-official-kafka-clients-real-atto.sh "$compiler" 19092 128
```

A compiler build, actor fixture, or TCP protocol failure is an explicit
failure. The test-only Java guest double is never substituted for real Atto.

<!-- atto-poc-roadmap-v1 -->
## Implementation roadmap

This is proposed work, not new verification evidence. Preserve existing holds and acceptance gates.

**First executable demonstration:** Extend existing verified client fixtures toward durable partition writes and restart recovery.

### Architecture
- partition log
- broker protocol adapter
- group coordinator
- storage
- metadata quorum

Keep state in explicit owners; use typed operations and bounded queues, with deterministic fixtures before real I/O.

### Milestones
1. Define state, operations, errors and a reference oracle; create an Atto package and runnable entry point if absent.
2. Implement the listed components and compare the demo with the oracle.
3. Add applicable actor isolation, cancellation, resource limits, and negative cases for invalid input, overload and duplicates.
4. Add applicable persistence and transport; test interruption, recovery, and deterministic replay.
5. Check the invariant below via property tests and bounded model checking/SMT where practical; document assumptions and counterexamples.
6. Qualify real guest execution and benchmark fixed workloads (throughput, p50/p95/p99 latency, peak memory, allocations).

### Acceptance criteria
- Committed offsets monotonic; acknowledged durability only with executed persistence evidence.
- Distinguish planned, implemented, and executed behavior; do not claim production readiness.
- Qualify applicable Java, Rust, LLVM, Forge, Cranelift, .NET, WASM and JS separately; AOT and zero-guest-GC where supported. Record source/compiler SHA, command, runner and outcome; zero-step CI is NOT_EXECUTED and host-only tests do not certify guests.
- Keep negative tests, formal assumptions and reproducible fixtures. Report compiler/runtime/library gaps upstream.

Suggested layout: `src/` domain and adapters; `tests/` fixtures; `formal/` models; `bench/` workloads; `docs/` evidence. See [Atto specification](https://github.com/atto-lang/atto-spec) and [POC conformance](https://github.com/atto-poc/atto-poc-conformance).
<!-- /atto-poc-roadmap-v1 -->

<!-- atto-poc-implementation-v2 -->
## Detailed implementation design (proposed)

### Components and ownership
Partition actor, append log, offset index, group coordinator, protocol adapter. Typed message contracts, explicit owners, bounded buffers.

### Algorithm and implementation order
Preserve existing staged Kafka compatibility gates. Prioritize Atto-owned durable segment append and recovery before quorum or exactly-once claims; use length/checksum-framed records and acknowledge according to documented fsync policy. Then implement group offsets and rebalance.

### Executable acceptance workload
Run pinned official Java clients against real guest; append binary payloads, restart, verify offsets/headers, reject truncated records and compare committed prefix; separately test group rebalance.

### Formal obligations
Check monotonic offsets, acknowledged prefix durability under specified fsync/crash model and fenced group generations. Document assumptions, bounds, solver and counterexamples; model results do not certify compiled guests.

### Benchmark
Producer/consumer throughput, fsync p99, disk bytes, lag and rebalance latency. Pin workload, source/compiler SHA, environment and actual runner; report raw samples, allocation and peak memory.

### Delivery gates
- Deterministic Atto fixture and independent oracle; negative cases.
- Execute real guest, then add persistence/transport and interruption tests as applicable.
- Formal checks and applicable backend parity; AOT/zero-guest-GC require evidence. Host-only and zero-step CI are not executed guest evidence.
<!-- /atto-poc-implementation-v2 -->
