# M2.1 bounded Fetch, async filesystem lane, 10k recovery gate

This commit is stacked on PR #12. All canonical source and tests live in this
Kafka repository. A private compiler source mirror is supplementary evidence,
not a substitute for a full exact-tree compiler checkout.

## Bounded actor-directed Fetch

The Atto actor owns its append-only record Array, read cursor, offsets and
visible high watermark. The bridge never copies the entire log or creates
a host-owned record index. For each Fetch it requests an actor-issued
`HIGH_WATERMARK`, checks it against its monotonic witness, then positions the
actor cursor with a fixed-width 17-bit `SEEK_BEGIN` → 17 × `S0`/`S1` →
`SEEK_END` protocol. 17 bits cover offsets 0..100000 without relying on
unsupported guest string/integer conversions. The bridge reads at most 64
records and 256 KiB per call with `NEXT`, validates nested Kafka CRC and
record layout, and returns only the requested contiguous window.

Each request takes O(17 + requested records) actor operations rather than
O(total stored records). If the first record exceeds the client's maximum,
return an empty response, never an unbounded buffer. Concurrent client
requests are serialized on the existing bounded ordered IPC lane and have
socket/IPC deadlines; failure closes the transport. No amount of hostile
client Fetches may direct the actor outside the 100,000 record cap.

## Disk admission, ownership, cancellation

The Atto actor reserves offset through PREPARE. The host transport
submits one append to a dedicated **single-thread, bounded filesystem task
executor**, then awaits the fsync completion before COMMIT and acks=1 success.
The actor never performs a blocking file syscall inside a critical handler.
This is asynchronous *filesystem task execution*, not pipelined/group fsync
or nonblocking platform I/O. At most one disk task is outstanding per
serialized actor command. There is no speculative or fake acknowledgment.

On fsync failure or deadline the bridge stops serving. During shutdown,
the disk executor is quiesced before the exclusive disk lease is released;
an unquiesced task leaves the lease held until process termination. A late
completion must never create a successful ACK after timeout.

## Acceptance gates

- Host Java source GHA: wire and IPC negative assertions, tight fetch
  window, offset=16 seek, 128-record SIGKILL/recovery.
- Rust independent oracle: checksum, rotation, torn and malformed entries.
- Source-repository 10k Java guest double: official Kafka clients write 10k
  acked records, forced SIGKILL, reread all binary keys/values/headers,
  append eight new records, verify 10008 and consecutive offsets.
- Compiler-backed Atto mirror: execute exact same 10k crash/recovery using
  exact Kafka blob identities; record compiler carrier HEAD/tree separately
  and classify as **partial compiler source**, not full compiler.
- Kafka client perf: Atto vs Java test double, 10k sequential ACK/fsync
  operations, record throughput, end-to-end throughput and p50/p95/p99.
  This is not an Apache Kafka Java *server* benchmark.

The 10k and real-Atto gates are NOT_EXECUTED unless matching nonzero-runner-step
receipts at the exact source SHA exist. Live Kafka service and multi-node
durability remain out of scope; development listener is loopback only.

## Full mainline blockers

PR #8 must receive independent review and merge before #9 retargets to
main. PR #9 must independently pass exact-head checks and approval
before #12 retargets and merges. This PR comes afterward. Do not merge a
stacked PR out of order or bypass review/CI gates.
