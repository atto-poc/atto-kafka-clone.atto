# M5 — ATK3 kernel write failures and actor cancellation

This PR is stacked on M4 #20, which depends on ATK3 #17 → #14 → #10 → #9 → #8.
The Rust ATK3 primitive continues to own **only file handles/physical I/O**;
the actual Atto actor owns offset reservation, sealed generation and Kafka
commit/acknowledgment. The Java bridge is a trusted supervisor, not a message
store.

## Exact tested failure types

**Linux RLIMIT_FSIZE / kernel EFBIG:** Native Rust tests invoke the *actual*
`prlimit(RLIMIT_FSIZE)` syscall on a running Rust ATK3 disk-process, AFTER
the supervisor has successfully activated its generation. The kernel permits
only 16 bytes of a 32-byte ATK3 header; the subsequent write fails with EFBIG.
The test proves that no `SYNCED` receipt was emitted, recovery fails closed,
the uncertain bytes remain unchanged, and the activation journal remains
independently validated. A separate test denies writing the first activation
journal record by setting the file-size limit to zero; Rust emits no `ACTIVE`
and a clean restart does not falsely advance the generation.

These tests are genuine kernel-enforced short writes and file-size errors,
**not actual ENOSPC**. `prlimit` cannot certify behavior on a full volume or
on a disappearing block device; those remain future requirements.

**Cancellation exactly before a real fsync syscall:** A test-only Rust feature
adds `FaultPhase::BeforeLogFsync` after a complete physical `write_all`
but before `File::sync_data()`. In an explicitly `fault-injection`-compiled
binary, the test-only environment selects a bounded filesystem rendezvous
gate; normal production binaries have NO gate environment-variable reader,
no wait loop, and no public gate flag.

A Rust integration test holds that barrier, verifies the old process retains
its real OS writer lease and cannot report `SYNCED`, attempts a second writer
(which must fail), then sends **SIGKILL** to the first worker and confirms no
late receipt. The new supervisor obtains a strictly higher M4 activation,
replays any fully written but *not fsynced* record visible in the OS page
cache, and rejects stale-generation writes. That visibility is **not power
loss evidence**.

**Real Java supervisor cancellation:** The Java bridge previously closed
buffered IPC streams before reaping Rust workers. `BufferedReader.close()`
could block on a concurrent `read()` monitor, delaying cancellation while
the storage process retained its lease. The bridge now fences the Atto actor,
forcibly terminates/quiesces the Rust storage worker and waits for process
exit before closing reader/writer streams. If a process cannot terminate,
its **kernel-held** lock keeps replacement activation out; no optimistic
assumption of lease release is made. The Java test harness exercises this
with a live Rust process, blocked pre-fsync writer and a competing supervisor.
It tests both the Java actor double (HOST_ONLY source CI) and real compiled
Atto actor (separate JDK25 carrier).

## Execution and limits

- Rust tests only; Java IPC and official Kafka Java clients, no Python.
- Native Linux x86_64 kernel tests in GitHub Actions. Exact SHA/tree and
  nonzero executed steps mandatory; `steps=[]` is runner-admission failure.
- JDK25 funded carrier must use the exact Kafka source Git blobs and run the
  real compiled actor with the cancellation test, existing eleven M4 fault
  phases and official Kafka-client 10k ACK → SIGKILL → 10k recovery → +1k.
  A *partial 362-source compiler carrier* is real guest execution, but not
  full exact compiler-tree certification.
- No real blocked kernel `fsync` is simulated; the test barrier is precisely
  **before** the syscall. No ENOSPC, eBPF fault injection, filesystem remount
  errors, power-cut testing, replicated consensus, network fencing, signed
  supervisor epochs or exactly-once Kafka production is claimed.
- Unacknowledged fsynced (or still page-cache-visible unfsynced) records can
  replay; retry without producer sequence fencing can duplicate them.
- This is a draft until all exact-head evidence passes and an independent
  reviewer approves. Do not merge the ATK1 Java storage stack concurrently.
