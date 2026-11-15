# Atto Kafka Clone

An AttoLang-first implementation of a Kafka-compatible partitioned event log, developed **entirely in this repository**.

## Verified status

**EXPERIMENTAL / NOT A KAFKA REPLACEMENT.** This repository is being implemented in stages. Documentation and `.atto` source contracts are **not** evidence of native compilation, network interoperability, durable writes, or distributed consensus. Host-only protocol tests do not count as Atto guest execution. No conformance, throughput, replication, or exactly-once guarantees may be claimed without executed evidence at a pinned source/compiler SHA.

| Gate | Status |
| --- | --- |
| Atto actor partition smoke | NOT_EXECUTED until compiler-backed guest test |
| Kafka TCP wire parser | HOST_ONLY_EXECUTED_PASS; see hardening audit receipts |
| Atto-owned durable log + fsync | NOT_IMPLEMENTED |
| Official Kafka producer/consumer interoperability | NOT_EXECUTED (experimental loopback adapter is not verified Atto execution) |
| KRaft metadata quorum | NOT_IMPLEMENTED |
| Replica ISR/leader fencing | NOT_IMPLEMENTED |
| Transactions/security/compaction | NOT_IMPLEMENTED |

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

The script requires a **built** Java/GraalVM compiler and conformance classpath from that checkout. It compiles the trusted guest launcher, runs `guest/partition_actor_smoke.atto` and diffs against its expected stdout. A compiler failure remains a failure; no mock guest is used. This test is NOT_EXECUTED until receipts exist.

## Safety

Development endpoints must bind `127.0.0.1` only. No public listener until TLS, authentication, authorization, quotas and failure handling are implemented and tested.

## Standalone Java comparator (NOT an Atto adapter)

`bash scripts/test-host-wire.sh` now also compiles and runs `KafkaJavaReferenceServerTest`, exercising a real independent Java Kafka TCP endpoint for a deliberately narrow single-node/one-partition subset: ApiVersions v0-v3, Metadata v0, Produce v3, Fetch v4, and ListOffsets v1. It uses the bounded `KafkaPartitionReference` with atomic watermark/snapshot, batch CRC checks and copy-on-append/fetch. The CLI is `java -cp <compiled-classes> KafkaJavaReferenceServer 19092` and binds only to 127.0.0.1.

This reference is **volatile and unauthenticated**: no WAL/fsync, groups, transactions, idempotence, replication, or Kafka compatibility certification. Unlike the host transport for the Atto guest, this clearly labeled comparator owns a Java-only partition and **never** calls Atto. It must not be mistaken for a completed Atto implementation.

## References

- Apache Kafka protocol: https://kafka.apache.org/protocol.html
- Kafka record batch format: https://apache.googlesource.com/kafka/+/HEAD/docs/implementation/message-format.md

Apache Kafka is a trademark of the Apache Software Foundation. This is an independent compatibility project.
