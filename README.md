# Atto Kafka Clone

An AttoLang-first implementation of a Kafka-compatible partitioned event log, developed **entirely in this repository**.

## Verified status

**EXPERIMENTAL / NOT A KAFKA REPLACEMENT.** This repository is being implemented in stages. Documentation and `.atto` source contracts are **not** evidence of native compilation, network interoperability, durable writes, or distributed consensus. Host-only protocol tests do not count as Atto guest execution. No conformance, throughput, replication, or exactly-once guarantees may be claimed without executed evidence at a pinned source/compiler SHA.

| Gate | Status |
| --- | --- |
| Atto actor partition smoke | **EXECUTED_PASS**: 4 Java/GraalVM JUnit tests, [private CI #43102868051](https://github.com/zed-pkg-test/formal-methods-cross-check/actions/runs/43102868051), audited 362-blob compiler subset |
| Kafka TCP wire parser | HOST_ONLY_EXECUTED_PASS; see hardening audit receipts |
| Experimental single-node durable Atto actor + Rust fsync helper | **PARTIAL_EXECUTED_PASS**: real Atto actor recovered **10,000/10,000 fsync-acknowledged Kafka records** after SIGKILL and continued to 11,000, [partial compiler carrier #43127975234](https://github.com/zed-pkg-test/formal-methods-cross-check/actions/runs/43127975234); no native Atto async files or full compiler-tree certification |
| Official Kafka Java producer/consumer via host-only test double | HOST_ONLY_EXECUTED_PASS: 128 records at e93707e7 (not a real Atto guest) |
| Official Kafka producer/consumer via REAL Atto actor | **EXECUTED_PASS**: 128-record acceptance [CI #43103540428](https://github.com/zed-pkg-test/formal-methods-cross-check/actions/runs/43103540428) and **1,000-record stress PASS** [CI #43104031670](https://github.com/zed-pkg-test/formal-methods-cross-check/actions/runs/43104031670), with exact binary keys/values/headers; NOT full compiler-tree certified |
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

The script requires a **built** Java/GraalVM compiler and conformance classpath from that checkout. It compiles the trusted guest launcher, runs `guest/partition_actor_smoke.atto` and diffs against its expected stdout. A compiler failure remains a failure; no mock guest is used. Real compiler-backed actor execution passed in the linked private CI carrier; this local checkout script still requires its own exact-head execution receipt.

## Safety

Development endpoints must bind `127.0.0.1` only. No public listener until TLS, authentication, authorization, quotas and failure handling are implemented and tested.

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

## M2 durable partition-log reference (not a native Atto broker)

The new no-dependency Rust recovery oracle in rust/src/durable.rs implements
bounded append-only segments, strict Kafka magic-2 and envelope CRC32C, index
reconstruction, fsync barriers, tail-tear handling, offset/epoch validation,
and corruption fail-closed behavior. Test with:
cargo test --offline --manifest-path rust/Cargo.toml

The Rust recovery oracle itself is HOST-ONLY. The original legacy Atto
partition fixture remains ephemeral. PR #14 adds a SEPARATE real Atto actor
with prepare -> Rust fsync -> actor commit, recovery before READY, and bounded
indexed disk fetch. The private partial compiler carrier actually executed
10,000 fsync-acknowledged Kafka records, SIGKILL, restart and byte-exact replay,
followed by 1,000 more at continuous offsets: run #43127975234.

The native Atto async file API, full compiler Git-tree certification, true
supervisor-generation fencing, full-compiler-tree and native async file gates, power-failure proof,
KRaft/ISR, public-network security and production deployment remain unproven.
See docs/M2_DURABILITY_CONTRACT.md and docs/M2_ACTOR_DISK_INTEGRATION.md.
Run the real guest gate with scripts/test-official-kafka-clients-durable-atto.sh.
