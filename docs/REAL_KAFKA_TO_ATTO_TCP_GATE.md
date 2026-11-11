# Real Kafka client -> real compiled Atto guest loopback CI

This integration is explicitly **different** from the host-only Java test
double. The source-of-truth launcher is
`scripts/test-real-atto-kafka-carrier.sh` in this repository.

The temporary **private** compiler source carrier verifies:
- exactly 362 compiler source-manifest blobs (360 historical baseline plus
  TypeChecker and evaluator blobs pinned to Java PR #2883), a **partial**
  compiler slice, not the original complete Git tree;
- exact Kafka Git blobs for 6 Java bridge/guest-launcher classes, the
  unmodified Kafka Java client contract test, its Maven pom, the script,
  the actual `.atto` guest source and both transcript fixtures;
- compiler build via fresh Maven `clean compile`, real `.atto` stdin
  transcript, THEN Kafka loopback listener and official Java producer/consumer.

The Java guest process exclusively owns the append-only array and offsets.
The bridge handles framing and quotas. No fake Java guest class or Java log
backend is compiled into this test.

**Pass** only if the runner actually executes nonzero steps, the preflight
transcript matches, the bridge binds `127.0.0.1`, and official Java Kafka
clients confirm 128 consecutive offsets plus binary keys/values/headers.
Always report compiler *source subset* scope separately from exact-head
Kafka source blobs. A green host-only test is insufficient.

The broker remains ephemeral and single-topic/single-partition.
No durable fsync/recovery, consumer groups, KRaft ISR or public
network endpoint is certified by this integration.

## Executed loopback integration receipt

[Private CI run #43103540428](https://github.com/zed-pkg-test/formal-methods-cross-check/actions/runs/43103540428) completed with **11 executed job steps**, validated the six Kafka guest/test source blobs and 12 actual bridge/official-client blobs, and passed the complete real `.atto` IPC preflight before accepting TCP connections. The unmodified official Kafka Java 3.9.1 client then reported:

```
OFFICIAL_KAFKA_JAVA_CLIENT_CONTRACT=PASS sent=128 received=128 topic=events partition=0 binary_key_value_headers=PASS
ATTO_KAFKA_REAL_JAVA_CLIENT=EXECUTED_PASS count=128
```

Kafka source Git head `b945400abaa039103176b33903eab12f26af51b7`, carrier commit `d109bf682fd189e79d6a7a08d7e5095b5cb43208`, carrier Git tree `b44f3a5021dbff0241344d59c711a341d742bfc4`. Carrier compiler uses the audited 362-blob source subset with one additional exact stdin Option typing hunk from compiler PR #2883. This is **functional M1 evidence on a source subset**, not proof of a complete compiler build from exact upstream head or durable Kafka semantics.
