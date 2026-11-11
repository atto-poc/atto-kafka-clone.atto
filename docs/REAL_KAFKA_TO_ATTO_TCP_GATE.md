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
