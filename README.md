# Atto Kafka Clone

An AttoLang-first implementation of a Kafka-compatible partitioned event log, developed **entirely in this repository**.

## Verified status

**EXPERIMENTAL / NOT A KAFKA REPLACEMENT.** This repository is being implemented in stages. Documentation and `.atto` source contracts are **not** evidence of native compilation, network interoperability, durable writes, or distributed consensus. Host-only protocol tests do not count as Atto guest execution. No conformance, throughput, replication, or exactly-once guarantees may be claimed without executed evidence at a pinned source/compiler SHA.

| Gate | Status |
| --- | --- |
| Atto actor partition smoke | NOT_EXECUTED until compiler-backed guest test |
| Kafka TCP wire parser | NOT_EXECUTED until executable bridge tests |
| Atto-owned durable log + fsync | NOT_IMPLEMENTED |
| Official Kafka producer/consumer interoperability | NOT_EXECUTED |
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

## Safety

Development endpoints must bind `127.0.0.1` only. No public listener until TLS, authentication, authorization, quotas and failure handling are implemented and tested.

## References

- Apache Kafka protocol: https://kafka.apache.org/protocol.html
- Kafka record batch format: https://apache.googlesource.com/kafka/+/HEAD/docs/implementation/message-format.md

Apache Kafka is a trademark of the Apache Software Foundation. This is an independent compatibility project.
