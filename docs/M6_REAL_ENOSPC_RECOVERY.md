# M6: genuine kernel ENOSPC in an isolated 8 MiB tmpfs

Stacked on M5 PR #21 and M4 #20, preserving the canonical Rust ATK3 disk
primitive and true Atto actor authority. No cross-org source checkout tokens.
The test uses **only Rust + Java + real Atto**, not Python.

## What is actually exercised

GitHub's Linux runner mounts an **isolated, 8 MiB tmpfs** at a temporary
directory using mount privileges (fail if the mount capability is missing).
The test verifies an exact tmpfs mountpoint and capacity before writing.
All filler bytes are confined to this mount and unmounted on exit, never
written to the runner root or shared /dev/shm filesystem.

The independent Rust test uses the **unchanged production
`kafka_disk_primitive`**, not the opt-in application fault-injection binary.
It fills the private tmpfs until a real Linux `write()` returns errno 28
(`ENOSPC`), and checks:

1. **Epoch-journal ENOSPC** after `RECOVERED 0 0`: no `ACTIVE 1` receipt,
   no fabricated epoch, and only the real, unpersisted epoch may be
   activated on restart.
2. **Append ENOSPC / torn payload**: first acknowledge several valid,
   fsynced Kafka records. Align the next ATK3 record to cross a new
   physical 4 KiB tmpfs page; exhaust all free blocks; the kernel
   partially writes the record and returns ENOSPC. No `SYNCED` receipt
   may be issued, the previously acknowledged prefix must be byte-exact,
   the uncertain torn tail must be retained, and restart **fails closed**
   instead of silently truncating or inventing ACKs.
3. **Segment-rotation ENOSPC** using a deliberately small, bounded Rust
   segment configuration: a failed new segment allocation must not
   advance the offset, lose any fsynced earlier segment, or silently
   convert damaged state into valid acknowledged data.

The Java bridge test also runs the physical **production** Rust binary
against either a clearly labeled **Java actor double (HOST_ONLY CI)** or
the **real compiled Atto actor** (JDK25 funded carrier). It proves actual
kernel ENOSPC after valid actor acknowledgments never escapes as a
successful Kafka append, and refuses recovery of uncertain bytes.

The real-Atto carrier must rerun the M5 physical-failure/cancellation suite,
the M4 eleven injected fault stages, and the official Kafka Java client
10,000 ACKed -> SIGKILL -> 10,000 verified -> 1,000 more.

## Important limits

- **Real Linux ENOSPC** on a private tmpfs is not block-device ENOSPC with
  delayed writes, writeback cache failure, battery-backed RAID, ext4/xfs
  journaling, or actual electrical power loss. The tmpfs case does not
  establish those properties.
- The M5 controlled cancellation barrier is immediately **before**
  `fsync`, not a kernel thread blocked *inside* `fsync`.
- A fully written but unacknowledged record may replay, and a Kafka
  retry may duplicate it. At-least-once semantics, not exactly once.
- The Atto actor alone reserves offsets, performs generation-fenced
  `COMMIT`, and controls success ACK. Rust owns file I/O only.
- The funded compiler carrier is a **partial 362-source Java compiler
  mirror**, not a verified exact complete compiler tree.
- No multi-broker ISR/KRaft, network partitions, signed supervisor leases,
  NativeAOT five-backend parity, full compiler certification, TLS/ACL,
  100k memory envelope or actual Apache Kafka server comparison.
- Exact PR source/blob identities and non-zero executed runner steps are
  mandatory; a missing runner or an unmountable tmpfs is a **failed gate**,
  not a passing fallback.
