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
