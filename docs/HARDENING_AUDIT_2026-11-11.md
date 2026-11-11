# Kafka transport, actor IPC and record-format hardening audit

Audit date: 2026-11-11. Source baseline: merged `main` commit
`eab36e5d728e3e04d3cd11855172de78595f7178` (PR #1).
All code and tests stay in this repository. **Java and Rust only, no Python tests.**

## Findings remediated in this PR

| Finding | Severity | Change | Executable regression |
| --- | --- | --- | --- |
| Transactional ID parsed then discarded; unsupported transactional request could be acknowledged as normal Produce | High correctness | Preserve transaction ID in typed Produce request, fail closed before guest append | Java TCP test rejects transaction and verifies log unchanged |
| Control/transaction record-batch attribute flags could reach append path | High correctness | Explicit reject for bits 0x10/0x20, plus producerId fence | Java CRC-recomputed batch negative tests |
| Actor returned offset accepted regardless of expected append sequence | High correctness | Validate actor-issued offset against independent monotonic witness, never allocate host offsets | Duplicate-offset IPC test closes without second ACK |
| Actor returned partial snapshot could be exposed as complete log | High correctness | Validate snapshot record count against witnessed actor append sequence | Missing/invalid NEXT IPC tests fail closed |
| No record-count admission guard separate from byte quota | Medium resource use | Enforce MAX_RECORDS on append and MAX_LOG_BYTES on read/write | Bounded bridge/IPC tests and negative paths |
| Fetch `read_committed` was accepted without transactional visibility | High correctness | Reject unsupported isolation mode | Java TCP read_committed rejection |
| Fetch above high watermark returned an empty success instead of reporting unsupported/out-of-range behavior | Medium correctness | Fail closed pending Kafka error-code response implementation | Java TCP out-of-range fetch rejection |
| ListOffsets timestamps narrowed from i64 to i32 | High correctness | Compare full 64-bit sentinels without truncation | Java TCP rejects 0x00000001ffffffff |
| CRC tests came from one Java implementation | Medium test confidence | Independent Rust CRC32C/batch validator, shared golden fixture and deterministic mutation/fuzz | Java + Rust workflows |

A fail-closed TCP close is **not** an interoperable Kafka error response. This is
temporary hardening for an experimental subset. A real broker must send
protocol-correct version-specific errors for normal invalid client requests,
subject to authentication/security constraints.

## Executed CI receipts

- Java host-only: [run #43089266228](https://github.com/atto-poc/atto-kafka-clone.atto/actions/runs/43089266228)
  at exact head `bd56259906e9db136fbe118f13763d2822dead0f`:
  eight job steps; 76 wire parser/safety assertions, 1,500 deterministic Java
  fuzz cases; real loopback ApiVersions v0/v3 socket test; 135 TCP+IPC bridge
  assertions against a **test-only Java guest double** (concurrent appends,
  transaction/epoch rejection, bad ACK, duplicate offset, missing/bad record).
- Rust host-only: [run #43089266242](https://github.com/atto-poc/atto-kafka-clone.atto/actions/runs/43089266242)
  at exact same head: six executed job steps, six passing tests and 5,000
  deterministic fuzz inputs. Standard CRC32C vector, magic-2 framing, every
  covered-byte mutation, every truncation, recomputed-CRC semantic negatives.
- The canonical shared fixture is `fixtures/kafka_magic2_one_record.hex`,
  Git blob `bacf44ab6495922eb5b672ef2a0d1ed14ef84384`. Java emits exact
  matching bytes, while Rust validates independently.

**All above evidence is HOST_ONLY**. Neither workflow executed the real Atto
compiler, genuine `.atto` actor guest, a standard Kafka client, or durable storage.
`steps=null` / `runner_id=0` would be admission failure, not evidence.

## Remaining high-priority risks (NOT IMPLEMENTED / NOT EXECUTED)

1. **Actual guest:** `guest/kafka_partition_stdio.atto` and real compiler-backed
   actor IPC remain NOT_EXECUTED on this PR. The test-only mock is never installed
   in the server release and cannot establish actor isolation or correctness.
2. **Atto lifecycle/ownership:** the guest uses legacy `on_start` and `receive`
   with mutable actor fields. The target language model requires explicitly
   runtime-controlled `external mtd init` / `external mtd receive`, with
   private ingress and no direct guest calls, plus sealed `state{}` and critical
   state loans. These require acceptance tests on the actual selected compiler;
   do not rewrite the only candidate fixture into unverified syntax without
   preserving the executable regression witness.
3. **Storage durability:** no segment append/fsync/recovery, corruption
   quarantine or failure-atomic checkpoint. Current log is memory-only and
   disappears on restart. `acks=1/all` do not convey production durability.
4. **Efficiency and limits:** the current `RESET/NEXT` fetch snapshots the whole
   actor log and shares a serialized IPC lane. The 8 MiB/4,096-entry host guard
   is deliberately small; implement actor-native offset-bounded incremental
   reads, backpressure, cancellation, and per-actor memory quotas before scale.
5. **Protocol compatibility:** no complete Kafka version matrix, consumer groups,
   advertised security protocols, API-specific error codes, compression,
   idempotence, KRaft or ISR replication. Do not expose to public internet.
6. **Actual clients:** test unmodified Kafka producer and consumer using the
   real actor, then add crash/restart, duplicated requests and adversarial
   records against exactly pinned compiler/source commits.

## Run locally

```sh
bash scripts/test-host-wire.sh
cargo test --offline --manifest-path rust/Cargo.toml
```

No Python scripts, Python test drivers, or Python CI jobs are involved.
