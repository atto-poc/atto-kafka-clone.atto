# LLVM Kafka execution gate (experimental)

This repository requires **real native compiler-produced Atto code**, rather
than a C++ actor double or a misleading host-only benchmark.

`guest/kafka_partition_scalar_native.atto` tests a pure scalar subset of the
partition state machine: matching PREPARE/SYNCED offsets may advance a
committed next offset, stale/mismatched offsets do not advance it, and Fetch
visibility never exceeds the committed high watermark. It returns exit code
42 only after checking the accepted/rejected transitions.

That source can be compiled by `oreslang-source.llvm` into LLVM IR and linked
to actual native machine code at Clang O0 and O2. The independent identical
fixture is also under LLVM repo `tests/fixtures/`. Both file Git blob SHAs
must match before any cross-repo scalar equivalence claim.

Local proof (requires a clean exact-pinned LLVM compiler checkout):

```sh
export KAFKA_SOURCE_EXPECTED_HEAD="$(git rev-parse HEAD)"
export LLVM_SOURCE_EXPECTED_HEAD="$(git -C /path/oreslang-source.llvm rev-parse HEAD)"
bash scripts/test-kafka-llvm-scalar.sh /path/oreslang-source.llvm
```

The script builds the real `oreslang-llvmc`, emits IR from this Kafka
`.atto`, links at O0 and O2 and requires exit 42, with no unexpected
stdout/stderr. It separately requires the **full durable actor guest** to
fail compilation without emitting IR until native actors, await, mailbox,
stdio input and supervision are actually implemented and executable. That
negative gate is not a broker pass. No host Java actor substitute is allowed.

The **actual** Kafka broker remains Java/GraalVM-compiled Atto
`guest/kafka_partition_durable_stdio.atto` owning offsets and ACK decisions,
with narrow Rust fsync primitives. This LLVM scalar milestone does not provide
native broker network operation, durable Atto IO, Kafka record processing,
message delivery, or cross-backend throughput comparison.

Next gates are a real LLVM native actor+mailbox/stdio guest, compatible actor
shutdown/fence semantics, and then a complete official-client/10k-SIGKILL/
recovery run with native LLVM guest on the exact repository/compiler heads.
No backend is called a Kafka implementation before those tests pass.
