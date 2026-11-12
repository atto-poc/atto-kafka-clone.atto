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

## Native LLVM integer-message actor vertical slice

The second byte-identical file, `guest/kafka_partition_actor_native.atto`,
executes actual `define actor KafkaPartition`, `spawn`, `send`, `stop` on
the compiler-emitted native OresVM MAIN-domain runtime (LLVM counterpart under
`tests/fixtures/`). The actor owns a rolling base-11 ingress-order digest,
awaits the native READY continuation, and then accepts five ordered integer commands. The separate scalar fixture checks the offset
transition rules.

The LLVM native execution test links **compiler-produced IR**, not host actor
emulation, to the repository's `ActorOwnedI64Heap`, `NativeActorScheduler`,
`NativeOresVM`, `SourceActorBootstrap`, and continuation/trace C runtime.
At O0 and O2 it requires OS exit 43 and a genuine native runtime receipt
with exactly five accepted commands, `processed + abandoned == 5`,
prefix-correct ordering digest, one physically released actor heap and the
four-domain MAIN routing receipt. The runtime may legitimately abandon queued
DATA on STOP, so no test claims all five were processed.

This is an **integer-only compiled actor milestone**. The full durable actor
still needs typed string/Bytes mail, actual stdin/async processing, broker
TCP integration, Rust fsync admission and replay tests, and supervisor
generation fencing parity. The new native actor proof does not replace
those failures or claim durable Kafka over LLVM.

The stronger LLVM fixture now requires physical initialization on the worker (`constructor_on_worker=1`), READY (`ready=1`), and exactly one native `SOURCE_AWAIT_READY_TRACE_PASS` receipt with verified suspension/resumption. A no-startup immediate-stop receipt can no longer pass the native actor gate.
