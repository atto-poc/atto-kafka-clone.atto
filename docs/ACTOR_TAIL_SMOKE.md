# Actor-owned partition tail smoke

`guest/partition_actor_smoke.atto` now supports `TAIL` in the experimental, volatile single-partition actor. `TAIL` sends the latest appended string from the actor-owned `records` array, or `MISSING` before the first append. The state is never exposed to a Java or Rust implementation. This adds a bounded **read-after-append** behavior to the compiler guest fixture, not a Kafka `Fetch` API or durable log.

The smoke driver verifies:
1. `TAIL` and `FETCH0` are `MISSING` before any append.
2. Append of `record-a` receives `APPENDED`, then `TAIL` yields `record-a`.
3. Append of `record-b` receives `APPENDED`, then `TAIL` yields `record-b`.
4. Indexed `FETCH0` and `FETCH1` still yield their respective records.
5. An unknown command yields `INVALID`; `STOP` awaits actor completion.

Execute `bash scripts/run-atto-actor-smoke.sh /absolute/path/to/oreslang-source.java` using a real built compiler. It checks the **exact** expected output and prints a fixture blob and compiler commit. The existing host-wire CI is reference-only and does **not** execute this actor. No LLVM/.NET parity, persistence, KRaft, producer acknowledgements or Kafka wire interoperability is asserted.

**Evidence pending:** this patch has not been executed with the full compiler-backed actor guest in this session.
