# Atto Kafka Clone

An AttoLang-first implementation of a Kafka-compatible partitioned event log, developed **entirely in this repository**.

## Verified status

**EXPERIMENTAL / NOT A KAFKA REPLACEMENT.** This repository is being implemented in stages. Documentation and `.atto` source contracts are **not** evidence of native compilation, network interoperability, durable writes, or distributed consensus. Host-only protocol tests do not count as Atto guest execution. No conformance, throughput, replication, or exactly-once guarantees may be claimed without executed evidence at a pinned source/compiler SHA.

| Gate | Status |
| --- | --- |
| Atto actor partition smoke | NOT_EXECUTED until compiler-backed guest test |
| Kafka wire parser + loopback ApiVersions probe | HOST_ONLY_EXECUTED_PASS: [run 43086430208](https://github.com/atto-poc/atto-kafka-clone.atto/actions/runs/43086430208), 75 assertions, 1,500 fuzz cases, v0/v3 socket |
| Atto-owned durable log + fsync | NOT_IMPLEMENTED |
| Atto-backed single-partition TCP bridge | HOST_COMPILED; Atto IPC / official client integration NOT_EXECUTED |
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

## Run a real Atto actor guest (requires compiler checkout)

`bash scripts/run-atto-actor-smoke.sh /absolute/oreslang-source.java`

The script requires a **built** Java/GraalVM compiler and conformance classpath from that checkout. It compiles the trusted guest launcher, runs `guest/partition_actor_smoke.atto` and diffs against its expected stdout. A compiler failure remains a failure; no mock guest is used. This test is NOT_EXECUTED until receipts exist.

## Experimental single-partition Atto-backed bridge

`bash scripts/run-atto-kafka-loopback.sh /absolute/oreslang-source.java 19092`

This **candidate** requires an already-built private Atto Java/GraalVM compiler checkout and a real, passing actor IPC preflight. The Java process handles only Kafka TCP frames/serialization; the Atto actor owns a single in-memory log for topic `events`, partition `0`. Supported protocol subset is ApiVersions 0-3, Metadata 0, Produce 3, Fetch 4 and ListOffsets 1; one record per uncompressed batch. Unsupported transactions, idempotent producers and compression fail closed. No restart persistence, consumer groups, replication, TLS, or public binding. See `docs/EPHEMERAL_TCP.md`.

The host-only CI **does not** execute this broker against a real Atto compiler; compiler-backed actor and Kafka-client interoperability remain unproved. Do not present this adapter as a Kafka replacement or a durable server.

## Safety

Development endpoints must bind `127.0.0.1` only. No public listener until TLS, authentication, authorization, quotas and failure handling are implemented and tested.

## Verified evidence

The latest observed host-only executed receipt is [run #43086430208](https://github.com/atto-poc/atto-kafka-clone.atto/actions/runs/43086430208) for exact head `7394f22ae769ceba159ded1ee0a7ae52ddd67c5a`, 8 nonzero job steps, `HOST_ONLY_KAFKA_WIRE_PASS assertions=75 fuzz_cases=1500`, and `HOST_ONLY_KAFKA_TCP_APIVERSIONS_PASS versions=0,3`. Atto actor and full broker: **NOT_EXECUTED**.

Implementation and evidence issues: [actor compiler #2](https://github.com/atto-poc/atto-kafka-clone.atto/issues/2), [TCP producer/fetch #3](https://github.com/atto-poc/atto-kafka-clone.atto/issues/3), [durability #4](https://github.com/atto-poc/atto-kafka-clone.atto/issues/4), [groups #5](https://github.com/atto-poc/atto-kafka-clone.atto/issues/5), [KRaft/ISR #6](https://github.com/atto-poc/atto-kafka-clone.atto/issues/6), [security/transactions #7](https://github.com/atto-poc/atto-kafka-clone.atto/issues/7).

## References

- Apache Kafka protocol: https://kafka.apache.org/protocol.html
- Kafka record batch format: https://apache.googlesource.com/kafka/+/HEAD/docs/implementation/message-format.md

Apache Kafka is a trademark of the Apache Software Foundation. This is an independent compatibility project.
