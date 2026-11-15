# Official Java Kafka client acceptance gate

The official Kafka Java client is used **only as a client**, not as a server
or message storage backend. The broker runtime is the Atto actor.

## Host-only protocol test

`bash scripts/test-official-kafka-clients-host.sh` uses Kafka Java client
3.9.1 against a **Java test-double guest** through the real loopback TCP bridge.
The test double never ships with the broker and these results must be classified
`HOST_ONLY`, **not** real Atto guest execution.

The official Kafka `KafkaProducer` disables idempotence, uses synchronous
single-record batches and verifies returned offsets. The official Kafka
`KafkaConsumer` uses manual partition assignment (no consumer-group support)
and verifies binary record payloads. The test runs 24 records initially;
scaling to 10,000 requires larger actor/IPC/segment limits, partition cursor
performance and a genuine Atto compiler-backed runner.

## Real Atto execution prerequisite

1. Check out and build `ores-truffle-oreslang/oreslang-source.java` with
   the actual mutable Map, stdin Option, actor execution fixes (currently
   in upstream PRs #2881/#2883).
2. Run `bash scripts/run-atto-kafka-loopback.sh /absolute/compiler 19092`.
   It **fails before opening a listener** unless the actual `.atto` fixture
   executes an exact expected IPC transcript.
3. Use the official Java client contract from this repo against that real
   listener (see `scripts/test-official-kafka-clients-real-atto.sh`).
4. Keep exact Git head, compiler head, guest blob, job attempt and executed
   step receipts. An unsigned/zero-step admission does not establish evidence.
5. Only after compiler-backed 24-record execution, increase to 10,000 and
   isolate transport overhead from actor/mailbox performance.

No Python tests. **EPHEMERAL, loopback-only.** No Kafka broker
compatibility claim until official client tests use the real actor.

## Safety coverage added

The official Java producer/consumer now verifies binary **keys, values and
Kafka record headers**, including NUL and non-UTF8 octets. Requests using
`acks=all` are explicitly rejected by the experimental bridge until real
Atto partition ISR/high-watermark replication exists. The live test uses
`acks=1` and remains **ephemeral**, not durable.

## Compiler source-domain audit (2026-11-11)

At compiler PR #2883 head `37c193922fec7175b5790d5135441c7f3fa1637b`,
`TypeChecker.closedScalarMapDomains` permits **only String or Symbol keys**;
Kafka's earlier `Map<int,string>` actor would fail closed at compile time.
The candidate actor now retains its log in its own `Array<string>`, using
`.add()`, `.get(index)`, and an actor-maintained monotone offset.
`NativeCollectionMemberRuntimeTest` in the compiler executes these array
operations under a real Java/GraalVM guest; **that does not prove this Kafka
actor source itself runs**. In particular, actor-owned array lifetime,
mailbox ingress, `stdio.stdin.read_line`, and publisher ordering still
require pinned compiler-backed tests. Never fall back to a host-side array
or record store if the guest fails to compile.
