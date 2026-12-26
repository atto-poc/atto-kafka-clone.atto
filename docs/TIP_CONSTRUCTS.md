# Tip-of-spec Atto source: construct traceability

Status: **TARGET SOURCE, NOT_EXECUTED.** Written on 2026-12-26 against
[atto-spec](https://github.com/atto-lang/atto-spec) `main` @ `79303cef` and
[atto-platform-conformance](https://github.com/atto-lang/atto-platform-conformance)
`main` @ `98f24aa6e`.

## Lanes

| Lane | Files | Status |
| --- | --- | --- |
| **Executed** | `guest/*.atto`, `tests/native/*.atto` | Unchanged. CI pins these exact blobs (`host-wire.yml`, `native-llvm-net-preflight.yml`), and the README's EXECUTED_PASS receipts are for them. |
| **Tip** | `src/**/*.atto`, `tests/scenarios/kafka_tip_self_test.atto` | A full broker written against the newest ratified **and** TARGET constructs, so the `atto-source.*` compilers have a real program to converge on. Replaces the old 66 lines of design stubs. |

`src/partition/stdio_bridge.atto` speaks the same line protocol as the
executed `guest/kafka_partition_stdio.atto`. The tip self-test replays that
lane's own `.input` file and requires its `.expected` output, so the two lanes
cannot drift apart.

| File | Role |
| --- | --- |
| `src/protocol/records.atto` | Magic-2 record batches: `packet {}` header, CRC32C, canonical zigzag varints, offset rewrite |
| `src/protocol/wire.atto` | Framing, request header, ApiVersions / Metadata v1 / Produce v3 / Fetch v4 / ListOffsets v1 |
| `src/partition/log.atto` | Pure partition log: leader-assigned offsets, HW <= LEO, bounded fetch, epoch cache, fenced truncation |
| `src/partition/leader.atto` | `serial actor PartitionLeader`: prepare, durable append, commit, acks 0/1/-1, ISR high watermark, epoch fencing |
| `src/partition/follower.atto` | `serial actor PartitionFollower`: fetch loop, divergence truncation under a newer epoch |
| `src/partition/stdio_bridge.atto` | Tip counterpart of the executed stdio guest |
| `src/groups/coordinator.atto` | Group membership protocol typestate and generation fencing |
| `src/transactions/coordinator.atto` | Event-sourced producer-id/epoch and transaction state machine (no EOS claim) |
| `src/controller/raft.atto` | KRaft metadata controller: pure vote decision, persist-before-reply |
| `src/broker.atto` | Supervisor, acceptor, connection actor with ordered pipelining |
| `src/main.atto` | Entry point |

## Design decisions worth reviewing

- **The serial actor is the command lane.** The old stub reached for a
  `PartitionCommandLane.acquire(self)` ticket. A `serial` actor already admits
  only one live receive across suspension (ARCHITECTURE invariant 8).
- **Prepare, persist, then commit.** The leader stamps the base offset with no
  visible effect, awaits the durable append outside any state guard, re-checks
  the epoch, and only then commits to the visible log. A storage failure
  leaves no trace, and a leader fenced during the await publishes nothing.
- **acks=-1 detaches the reply.** The mail is admitted, and its reply is
  settled once the high watermark passes the batch. Becoming leader under a
  newer epoch settles every waiter as `Fenced`, so no producer hangs
  (`language/actor-job-envelope-v1.md`: admission is not settlement).
- **Produce is never pipelined.** Other requests on a connection may be in
  flight together (up to 5), but responses are written in request order. A
  Produce first flushes everything ahead of it, so produce order at the leader
  equals the client's send order.
- **Message-driven loops, not detached tasks.** The follower fetch loop and
  the Raft election timer run as term-tagged delayed self-messages, and Raft
  votes come back as `VoteResult` mail. A `do nb` task may not capture actor
  state (`decisions/2026-12-22-suspension.md` rule 4), and a serial actor that
  awaited a peer could deadlock with a peer awaiting it.
- **Persist before reply.** The Raft term and vote are written before any
  response leaves the actor, and the self-vote is durable before the
  candidacy begins.

## Owner rules applied (2026-12-26)

These three rules come from the language owner. They are enforced with
`tools/lint_atto_owner_rules.py` (in the session workspace) and take precedence
over older spec examples that differ:

1. **Explicit returns.** A value-producing `{ ... }` block (a match arm block, a
   lambda body such as a `handle_state` callback, a `maybe ... else` arm) ends
   with `^ value`. Implicit results are allowed only in
   `if x then y else z fi` and in `::` callable bodies.
2. **`using ... as @name`.** A `using` scope binds a const alias with `@`, or a
   const-mut alias with `mut @` when the scope mutates the resource (writes,
   commits, accepts, sets span attributes).
3. **Ownership sigils at call sites only.** `take!`, `share!` and `copy!`
   appear on arguments, never in parameter, field or return types. Signatures
   use `mut` and `rebind`. `borrow!` is not written; borrowing is implicit,
   and a writable loan is `mut x`.

## Constructs used, and where they are specified

| Construct | Spec source | Used in |
| --- | --- | --- |
| `import x from std.y;`, `import ns`, `+src/...` | `language/static-imports-v2.md` | all |
| `packet { f: i64be, n: i32be, b: bytes[n], ..rest }`, `bytes[b \| rest]` | `spec/27-aot-overloads-nested-and-binary-patterns.md` §3, §3.1 | records, wire |
| Bitwise `&`, `\|`, `^^`, `<<<`, `>>>` with checked shift counts | `decisions/2026-12-22-arithmetic.md` | records |
| Pattern enums (`ApiKey`, `ErrorCode`) | `language/pattern-enums-v1.md` | wire, broker |
| Typed `match<T>` over tuples, `when` guards, ADT discard `Err()` | `language/typed-match-switch-arms-v1.md`, `language/adt-payload-discard-patterns-v1.md` | all |
| `seq` expressions inside lambdas, `?` returning from the lambda only | `language/return-shorthand-and-sequences-v1.md`, `spec/07-errors-and-failure.md` | wire, groups |
| Generic callables `fnc array<T>(..., fnc(ByteView) -> ...)` | `language/generic-callables-v1.md` | wire |
| Class `invariant`, `requires`, `ensures` (no `old(...)`, which is not admitted yet) | `language/design-by-contract-v1.md` | log, raft |
| `define newtype ... where ... end` | `language/opaque-newtypes-bounds-const-generics-v1.md` | log, groups, txn, raft |
| Persistent collections | `language/persistent-immutable-collections-v1.md` | log, stdio_bridge |
| `with { }` copy-update | `language/with-copy-update-v1.md` | records, log, groups, txn, raft |
| `define serial actor ... receives A \| B`, sealed `handle_state` | `spec/05-actors-and-state.md`, `decisions/2026-12-22-actor-hop-fences.md` | all actors |
| `init {}` + `take_init()` + `spawn ... with { init resources }` | `language/actor-spawn-options-v1.md` | all actors, broker |
| Typed request/reply, detached replies `mail.detach_reply()` / `settle` | `language/actor-job-envelope-v1.md` | leader, broker |
| `define protocol ... initial / state / terminal state` | `language/actor-protocol-typestate-v1.md` | groups |
| Event sourcing: pure decide/apply, append before apply | `architecture/event-sourced-actors-v1.md` | txn |
| `define supervisor`, `spawn_actor(..., restart: #permanent)`, `on_panic` | `spec/13-supervisor-hierarchies.md` | broker |
| `TaskFuture` pipelining, `task<T> { }`, `do nb task` capturing no actor state | `language/task-future-control-v1.md`, `decisions/2026-12-22-suspension.md` | broker, raft |
| Postfix channel reads `(reader >>)`, `<<` writes | `language/postfix-channel-read-expression-v1.md`, `language/io-direction-shorthand-v1.md` | broker, stdio_bridge |
| `using await ... as`, telemetry spans | `language/scoped-resource-timeout-v1.md`, `spec/27-telemetry-source-identity-and-tracing.md` | broker |
| Duration literals and arithmetic, delayed self-send | `language/timers-and-sleep-v1.md` | follower, groups, raft |
| Constructor overload by arity | `spec/27-aot-overloads-nested-and-binary-patterns.md` §1 | log |
| `#![permissions(...)]`, `#[test]` | `language/unified-annotations-attributes-v1.md`, `language/host-permissions-v1.md` | main, tests |
| Spread in list literals `[x, ...rest]` | `language/collection-slice-spread-v1.md` | tests |
| `import assert from std.assert;` | `language/standard-assert-module-v1.md` | tests |

## Not used, on purpose

- `overload` (not a keyword), `_blocking` helpers (rejected by the
  2026-12-22 suspension decision), `0x` / `0b` literals (not in the portable
  lexer), and `old(expr)` in postconditions (explicitly deferred by
  `design-by-contract-v1.md`).

## Surfaces this code assumes that the spec has not named yet

Each one should get an API decision or be renamed to whatever is ratified:
`Bytes.builder()` with endian-suffixed writers, `ByteView.slice` /
`slice_from`, `mail.detach_reply()` / `Reply.settle`, `actors.self_ref()` /
`send_after`, `actors.named` / `actors.register`, `checksum.crc32c` and
`signals.first_of`.
