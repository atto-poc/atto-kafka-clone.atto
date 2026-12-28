# Experimental single-partition Kafka TCP -> real Atto actor (NOT_EXECUTED)

The candidate guest `guest/kafka_partition_stdio.atto` is deliberately separate from
the compiler-backed smoke fixture. The JVM host may only do framing, bounded Kafka
protocol interpretation and command forwarding. The actual log map, append sequence,
offset allocation and read iteration live in one Atto actor.

## Protocol

Host sends one of:
- `APPEND\n<hex-batch>\n` => actor prints base offset (decimal integer) and driver prints `APPENDED\n`.
- `RESET\n` => `OK\n`, resets in-actor iteration cursor.
- `NEXT\n` => hex batch or `END\n`. Hex-only payloads cannot equal sentinel.
- `STOP\n` => actor exits.

Host serializes whole commands; a single Atto actor is the authority.
The native Atto runtime must execute it with actual typed mailbox operations.
The actor stores opaque batch hex strings in an actor-owned append-only Array<string>;
its array index is its Kafka offset. Unsupported Map<int,string> keys are never used.
The actor prints its allocated integer offset before the driver ACK; exact
output ordering must be proven in real guest tests.

## Mandatory limitations

- One topic `events`, one partition `0`; **one record per Kafka batch**;
  no compressed batches, no idempotent producers and no transactions.
- EPHEMERAL: records disappear on process restart. This is not a durable Kafka
  replica, even if `acks=1` succeeds.
- No native Atto TCP or filesystem. A host-only bridge owns network sockets,
  not state or offset allocation.
- `RESET/NEXT` scans all entries on each fetch: O(total log size), bounded by
  admission limit; this is a correctness prototype, not production fetching.
- On actor exception, stale output, bounded IPC timeout or protocol violation,
  bridge must kill the guest and stop serving, not fabricate a successful ack.
- Only bind loopback; no public endpoint, no TLS/ACL or quotas yet.
- Do not claim broker/guest passes until the launcher and an unmodified Kafka
  producer/consumer run at pinned compiler/source SHAs with nonzero CI steps.

## Run intent

`bash scripts/run-atto-kafka-loopback.sh /absolute/oreslang-source.java 19092`

This requires the compiler checkout already built (including the conformance
classpath file). The launch script first executes the genuine `.atto` actor against
`guest/kafka_partition_stdio.input` and checks `guest/kafka_partition_stdio.expected`.
If execution or ordering fails, it exits **before binding TCP**. Standard Kafka clients must be configured for non-idempotent
single-partition Produce while this subset is under validation.

See `docs/CONFORMANCE.md` and issue #3 for the actual acceptance gate.
