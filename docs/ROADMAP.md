# Single-repository implementation roadmap

M0 (foundation): package manifest, live Atto actor smoke candidate, Kafka binary parser and
CRC32C golden/negative test harness, architecture contracts and CI.

M1 (single broker): async listener or **narrow transport-only** host shim, ApiVersions,
Metadata, Produce, Fetch, ListOffsets, topic/partition metadata, typed Atto partition actor;
real client tests; max frame/connection/backpressure bounds.

M1.5 (durability): Atto-owned append/offset authority, segment rotation,
index recovery, fsync and crash/torn-record tests. ACK policies must be correct.

M2 (consumer groups): FindCoordinator, group membership generations, rebalances,
OffsetCommit/OffsetFetch on compacted internal topic, restart recovery.

M3 (multi-broker): KRaft metadata quorum, broker fencing, follower fetch replication,
leader epochs, ISR, high watermark, safe leader failover, 3-node chaos tests.

M4 (compatibility/security): idempotent producers, transactions/read_committed,
retention/compaction/tombstones, compression, SASL/TLS/ACL/quotas, rolling upgrades,
observability, bench harness and Docker/systemd/Kubernetes manifests.

## Done means

Compiler-backed Atto execution, actual supported Kafka API versions, persistence under
power-failure-like crashes, network security, malformed input containment, and
reproducible performance evidence. Write no compatibility claims for design-only code.
Do not deploy a public listener before authentication/TLS/ACL/quotas are verified.

## Packaging

All broker modules, fixtures, temporary transport adapter, scripts, tests, CI, docs
and deployment manifests remain under this repository. No split microservice repos.
