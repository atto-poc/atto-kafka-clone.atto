import dev.oreslang.runtime.ActorRuntime;
import dev.oreslang.runtime.SupervisorStorageEpochAuthority;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * HOST-side integration negative test using the ACTUAL Rust fsync process and
 * ACTUAL ActorRuntime supervisor ticket gate. No fake fsync, no Kafka ACK.
 * Guest actor/Kafka wire validation remains in the real-Atto client gate.
 */
public final class KafkaM5PhysicalTakeoverTest {
    private KafkaM5PhysicalTakeoverTest() { }

    private static void check(boolean result, String why) {
        if (!result) throw new AssertionError(why);
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3)
            throw new IllegalArgumentException("RUST_DISK_BINARY PARTITION_DIR GOLDEN_BATCH_HEX");
        Path path = Path.of(args[1]).toAbsolutePath().normalize();
        check(!Files.exists(path), "test requires fresh partition directory");
        byte[] batch = java.util.HexFormat.of().parseHex(
                Files.readString(Path.of(args[2]), StandardCharsets.US_ASCII)
                        .replaceAll("\\s+", ""));
        check(KafkaWire.parseBatches(batch).size() == 1, "invalid actual Kafka record fixture");

        try (ActorRuntime runtime = new ActorRuntime();
             KafkaAttoTcpBridge.Disk disk41 =
                     new KafkaAttoTcpBridge.Disk(args[0], path.toString(), true)) {
            var owner = runtime.createSupervisor();
            AtomicReference<KafkaAttoTcpBridge.Disk> disk = new AtomicReference<>(disk41);
            var gate = owner.registerStoragePartition("kafka/physical-takeover",
                    new SupervisorStorageEpochAuthority.DurableGenerationStore() {
                @Override public long currentGeneration() {
                    return disk.get().currentGeneration();
                }
                @Override public long reserveAndSyncNext(long expected, String token) {
                    return disk.get().fence(token, expected);
                }
            });
            var first = gate.activate();
            check(first.generation() == 1L, "first generation must be 1");
            var oldPhysical = gate.beginIo(first);

            // Real Rust append, segment/index sync, and ACK-ledger fsync.
            // The actor's COMMIT remains deliberately queued and unexecuted.
            disk41.append(0L, batch);
            AtomicInteger actorCommitCount = new AtomicInteger();
            AtomicReference<Runnable> delayedCommit = new AtomicReference<>();
            check(gate.enqueueCommitIfCurrent(oldPhysical, () ->
                    delayedCommit.set(actorCommitCount::incrementAndGet)),
                    "old generation may enqueue only before takeover");

            // Supervisor takeover revokes the old generation immediately,
            // but MUST refuse generation-42 admission with a live I/O loan.
            try {
                gate.activate();
                throw new AssertionError("unsafe takeover admitted while physical fsync loan exists");
            } catch (SupervisorStorageEpochAuthority.QuiescencePendingException expected) {
                check(!gate.physicallyQuiescent(), "loan must remain observable");
            }
            check(!gate.dispatchCommitIfCurrent(oldPhysical, delayedCommit.get()),
                    "revoked generation must not physically invoke old queued actor COMMIT");

            // Complete physical operation, kill the old disk helper and
            // wait for actual OS exit before obtaining a replacement lease.
            oldPhysical.close();
            check(gate.physicallyQuiescent(), "physical loan must drain");
            disk41.close();
            try (KafkaAttoTcpBridge.Disk disk42 =
                    new KafkaAttoTcpBridge.Disk(args[0], path.toString(), true)) {
                check(disk42.next() == 1L,
                        "fsynced but NOT actor-committed record should be recoverable as ambiguous");
                disk.set(disk42);
                var replacement = gate.activate();
                check(replacement.generation() == 2L, "durable next generation 42 must be allocated");
                check(!gate.dispatchCommitIfCurrent(oldPhysical, delayedCommit.get()),
                        "old queued callback must still be rejected after durable takeover");
                check(actorCommitCount.get() == 0,
                        "no Kafka actor COMMIT/ACK allowed for revoked generation");

                var currentIo = gate.beginIo(replacement);
                disk42.append(1L, batch);
                AtomicReference<Runnable> currentCallback = new AtomicReference<>();
                check(gate.enqueueCommitIfCurrent(currentIo, () ->
                        currentCallback.set(actorCommitCount::incrementAndGet)),
                        "new generation must enqueue its own actor commit");
                currentIo.close();
                check(gate.dispatchCommitIfCurrent(currentIo, currentCallback.get()),
                        "new current generation can physically dispatch");
                check(!gate.dispatchCommitIfCurrent(currentIo, currentCallback.get()),
                        "duplicate commit may not run");
                check(actorCommitCount.get() == 1,
                        "only new generation's actor commit permitted");
                check(gate.physicallyQuiescent(), "all physical loans drained");
            }
        }
        System.out.println("KAFKA_M5_RUST_FSYNC_QUEUED_TAKEOVER=EXECUTED_PASS "
                + "old_actor_commits=0 next_generation_commits=1");
    }
}
