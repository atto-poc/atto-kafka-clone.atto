# Real Atto Java/GraalVM Kafka guest admission

The authoritative JUnit canary is in
`tests/compiler/AttoKafkaCompilerGuestCanaryTest.java`. It is not a host-only
Kafka client simulation: it calls the real `OresCompiler.parseAndTypeCheck`,
runs the actual `.atto` source through `OresLanguage` in a GraalVM
`Context`, supplies exact stdin, and compares complete stdout bytes.

The following fixtures are authoritative **only in this Kafka repository**:

- `guest/partition_actor_smoke.atto`
- `guest/partition_actor_smoke.expected`
- `guest/kafka_partition_stdio.atto`
- `guest/kafka_partition_stdio.input`
- `guest/kafka_partition_stdio.expected`

The test is packaged for a temporary, private **Java compiler source
carrier** because a private cross-organization checkout cannot be performed
with the test repository's `GITHUB_TOKEN`. The carrier mirrors exact Git
blobs of these Kafka sources; no external checkout tokens are used. Always
print and verify the five Kafka fixture Git blob IDs and test blob ID,
compiler source snapshot and modified compiler blob IDs, as well as the
carrier's own commit/tree and nonzero runner step evidence. The partial
compiler carrier is **not** an exact full compiler Git tree and must not be
presented as one.

Evidence classifications:

- `GUEST_COMPILE_TYPECHECK`: compiler accepted real Atto guest source
- `GUEST_RUNTIME`: GraalVM evaluated the actor/mailbox/stdio transcript
- `BROKER`: separately, official Kafka Java producer and consumer can
  communicate with that exact compiled actor via TCP
- `DURABLE`: separate fsync/restart/recovery and disk failure tests

If any test fails, **do not** replace the Atto actor with a Java Map,
Java Array, or Java guest double. Keep the real Atto gate failed and
fix the compiler or guest source at the exact failing stage.

## Local reproducibility pin

`run-atto-kafka-loopback.sh` requires `ATTO_COMPILER_EXPECTED_HEAD` to
match the clean tracked compiler checkout. It recompiles that exact checkout
with Maven and writes the dependency classpath before running the actor IPC
preflight. This prevents reusing stale `target/classes` from a different
compiler branch as purported real Atto proof.

## Executed compiler finding and remediation (2026-11-11)

[Private carrier run #43100144364](https://github.com/voxletra/voxletra-e2e/actions/runs/43100144364)
ran all three true Java/GraalVM JUnit cases with **nonzero executed runner steps**:
1 pass (negative rejection of `Map<int,string>`), 2 errors. Both real
Kafka actor fixtures failed at compiler source admission:
`Oreslang ownership error: cannot mutate through read-only field`.
The compiler distinguishes reassignment capability (`let`) from **mutable
referent** capability (`mut`). Both actor-owned Array declarations now say
`let mut Array<string>`. The JUnit canary adds a negative mutation test
that removes `mut` from an actor field and requires a static rejection.

**Status:** patched guest source is not an EXECUTED_PASS until a *new* CI run
verifies exactly those updated blobs. No broker/TCP evidence from the failed
compiler canary. Keep the independent approval requirement on PR #9.

## Executed pass after actor mutability and stdin typing repairs

- [Private Java/GraalVM JUnit #43102868051](https://github.com/zed-pkg-test/formal-methods-cross-check/actions/runs/43102868051): **9 executed steps**, 4/4 real compiler-and-Truffle-guest tests pass, including actor-owned mutable arrays, stdin IPC transcript, and compiler-negative tests. Kafka PR source head `b945400abaa039103176b33903eab12f26af51b7`.
- [Private official Kafka client-to-Atto TCP #43103540428](https://github.com/zed-pkg-test/formal-methods-cross-check/actions/runs/43103540428): **11 executed steps**, 4/4 real JUnit tests, then **128 records produced and consumed** through the real `.atto` actor, binary keys/values/headers byte-exact and offsets consecutive.
- Compiler source: audited **362-file partial source mirror** based on `053b76b96ab65e560c21efbaa609fc8584e27868`, with Map TypeChecker/evaluator patches plus the exact `stdio.stdin.read_line(): Option<string>` hunk from Java compiler PR #2883 (combined TypeChecker Git blob `ec88d1ee9fe3111b5fa7a15b90c2fc450c921a85`). This is **not** full exact compiler Git head/tree identity and no Java Native Image or non-Java backend was executed.
- No Java test-double guest was used for these real-guest runs. The Kafka host-only CI and its source-repository review status are separate.

The previous failing carrier run remains important negative evidence; it is not overwritten by these later passed runs. The release still lacks durability, restart recovery, ISR/KRaft, consumer groups and security for public TCP binding.
