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
