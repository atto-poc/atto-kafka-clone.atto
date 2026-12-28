# Atto Kafka architecture and invariants

## Ownership boundaries

- `BrokerSupervisor`: owns lifecycle, configuration, and children, never raw partition-state memory.
- `ConnectionActor`: accepts framed Kafka requests, supports multiple outstanding correlation IDs; no offset authority.
- `PartitionLeader`: sole semantic owner of offset allocation and append visibility.
- `PartitionFollower`: independently durable replica; advances only by fenced leader epoch and valid log sequence.
- `ReplicaFetcherActor`: pulls data, applies backpressure, reports progress.
- `MetadataController`: KRaft quorum member for metadata and leader assignment.
- `GroupCoordinator`: membership generation, assignment, consumer offsets.
- `TransactionCoordinator`: producer IDs, epochs and transaction markers.

Actor isolation is not equivalent to durability, consensus or client interoperability.

## Critical safety invariants

1. One semantic owner for mutable partition state; many immutable readers permitted through checked sharing.
2. Partition offsets are 64-bit, strictly increasing per partition. No host adapter may invent them.
3. A completed append must have a specified durability/ack policy. Do not equate leader ack and ISR ack.
4. On a new leader epoch, old leader and stale actor generation must be fenced before any new commit.
5. Consumer-visible high watermark is below or equal to every eligible ISR replica's durable/readable progress, under the protocol's rules.
6. Group member generations and producer epochs reject stale operations.
7. Cancellation and actor termination must drain physical loans, in-flight fsync and outstanding IPC before reclaim.
8. Non-reentrant actor handlers + awaited I/O need explicit per-partition command admission and completion ordering.
9. No unbounded mailbox, read buffer, socket wait, write queue, record batch or memory allocation.
10. Corruption, truncated log, invalid CRC and missing key must fail deterministically and never silently succeed.

## Storage format

Kafka magic-2 record batches: baseOffset:int64, batchLength:int32, partitionLeaderEpoch:int32,
magic:int8, CRC32C:uint32, attributes:int16, lastOffsetDelta:int32, timestamps,
producerId:int64, producerEpoch:int16, baseSequence:int32, recordsCount:int32, records.
The CRC32C covers bytes starting at the attributes field (header offset 21) through
the end of the batch. See upstream Kafka message-format documentation.

On-disk segment files, offset/time indexes, atomic manifest replacement, recovery
and retention remain **unimplemented**, and are separate from the host-only binary
validator added in this foundation.

## KRaft vs partition replication

Controllers use Raft for metadata quorum. Data partitions use Kafka-style leaders,
followers, fetch replication, ISR membership and high watermarks. Do not run a
Raft consensus group for every partition, and do not mark Kafka data replication
ready from metadata-quorum tests.

## Native-Atto runtime gates

- async TCP listen/accept/read/write with deadlines and cancellation
- portable Bytes/byte buffers and big-endian codec; zero-copy borrowed slices
- actor-owned async file append/read/fsync, directory fsync and atomic rename
- quota-bound mailboxes, per-actor heaps/stacks, cooperative checkpoints
- sealed `state{}`, critical state loans and epoch-checked shared handles
- precise compiler/guest/backend identity for Java, LLVM, .NET, Wasm, Forge

Until these execute, the repository is an implementation *foundation*, not a working broker.


## Atto actor ingress parity gate (not executed)

The production actor interface must conform to the accepted AttoLang
contextual `external mtd` semantics: `init` is private, zero-argument,
void and invoked only by spawn/activation; `receive` is private,
takes one `ActorMail<T>`, returns void, and is invoked only by runtime
mailbox delivery. Public method/export visibility is distinct from runtime
external-ingress authority. Direct or captured calls to these entrypoints
must be rejected by compiler negative tests.

The current experimental guest is intentionally a **legacy compatibility
fixture** using `on_start` and `receive`. Do not claim that this fixture
proves the new grammar/ownership implementation; add compiler-backed
acceptance before switching the executable path.
