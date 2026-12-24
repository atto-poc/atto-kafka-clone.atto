import dev.oreslang.runtime.ActorRuntime;
import dev.oreslang.runtime.IsolatePolicy;
import dev.oreslang.runtime.SupervisorStorageEpochAuthority;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Integration negative: genuine Rust fsync + actual ActorRuntime.ActorCell
 * mailbox held during supervisor generation turnover. NOT source-level
 * Atto supervisor lowering; the compiled .atto broker is tested separately.
 */
public final class KafkaM6ActorIngressTest {
    private KafkaM6ActorIngressTest() { }
    private static void require(boolean value, String why) {
        if (!value) throw new AssertionError(why);
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3)
            throw new IllegalArgumentException("RUST_DISK_BINARY EMPTY_PARTITION_PATH GOLDEN_BATCH_HEX");
        Path partition = Path.of(args[1]).toAbsolutePath().normalize();
        require(!Files.exists(partition), "fresh partition required");
        byte[] golden = java.util.HexFormat.of().parseHex(
                Files.readString(Path.of(args[2]), StandardCharsets.US_ASCII)
                        .replaceAll("\\s+", ""));
        require(KafkaWire.parseBatches(golden).size() == 1, "real magic-2 fixture required");

        var started = new CountDownLatch(1);
        var unblock = new CountDownLatch(1);
        var replacementReceived = new CountDownLatch(1);
        AtomicInteger staleMutations = new AtomicInteger();
        AtomicInteger currentMutations = new AtomicInteger();

        try (ActorRuntime runtime = new ActorRuntime();
             KafkaAttoTcpBridge.Disk firstDisk = new KafkaAttoTcpBridge.Disk(
                     args[0], partition.toString(), true)) {
            var supervisor = runtime.createSupervisor();
            var currentDisk = new AtomicReference<>(firstDisk);
            var gate = supervisor.registerStoragePartition("kafka/m6-real-actor-ingress",
                    new SupervisorStorageEpochAuthority.DurableGenerationStore() {
                        @Override public long currentGeneration() {
                            return currentDisk.get().currentGeneration();
                        }
                        @Override public long reserveAndSyncNext(long previous, String token) {
                            return currentDisk.get().fence(token, previous);
                        }
                    });
            var first = gate.activate();
            require(first.generation() == 1, "first incarnation expected");
            var actor41 = supervisor.<String>spawnStorageBoundActorHost(gate, first,
                    IsolatePolicy.developer(), context -> (message, local) -> {
                        if ("HOLD".equals(message)) {
                            started.countDown();
                            if (!unblock.await(5, TimeUnit.SECONDS))
                                throw new IllegalStateException("blocked actor turn timed out");
                        } else if ("STALE".equals(message)) {
                            staleMutations.incrementAndGet();
                        }
                    });
            try {
                actor41.ready().get(5, TimeUnit.SECONDS);
                // A single epoch MUST NOT be assigned to two independent
                // ActorCells, even when the first owner is idle.
                require(!gate.physicallyQuiescent(),
                        "idle actor lifetime still claims partition");
                try {
                    supervisor.<String>spawnStorageBoundActorHost(gate, first,
                            IsolatePolicy.developer(), context -> (message, self) -> { });
                    throw new AssertionError("duplicate same-generation actor owner admitted");
                } catch (SecurityException duplicateRejected) {
                    // Expected: actor identity is a lifetime-exclusive claim.
                }
                actor41.send("HOLD");
                require(started.await(5, TimeUnit.SECONDS),
                        "actual ActorCell must physically execute mailbox turn");
                actor41.send("STALE"); // buffered in actual actor mailbox
                var fsync = gate.beginIo(first);
                try {
                    firstDisk.append(0, golden); // ACTUAL Rust segment/index/ACK-ledger fsync
                } finally {
                    fsync.close();
                }
                require(firstDisk.next() == 1, "durable, not-yet-guest-committed write");
                try {
                    gate.activate();
                    throw new AssertionError("generation 2 activated over running ActorCell");
                } catch (SupervisorStorageEpochAuthority.QuiescencePendingException expected) {
                    require(!gate.physicallyQuiescent(), "physical actor turn must still own carrier");
                }

                unblock.countDown();
                // Revocation does not mean retirement. Explicitly stop and
                // await real physical ActorCell finalization before takeover.
                actor41.cancel();
                require(actor41.awaitTermination(5, TimeUnit.SECONDS),
                        "old ActorCell must finalize before replacement");
                require(gate.physicallyQuiescent(),
                        "revoked actor lifetime must release its partition");
                firstDisk.close(); // wait for actual helper process death before new writer lease

                try (KafkaAttoTcpBridge.Disk secondDisk =
                             new KafkaAttoTcpBridge.Disk(args[0], partition.toString(), true)) {
                    currentDisk.set(secondDisk);
                    require(secondDisk.next() == 1,
                            "unacknowledged-but-durable offset 0 must be recovered as ambiguous");
                    var second = gate.activate();
                    require(second.generation() == 2, "durable generation monotonic after old actor");
                    require(staleMutations.get() == 0,
                            "revoked actor must not execute buffered stale message");
                    var actor42 = supervisor.<String>spawnStorageBoundActorHost(gate, second,
                            IsolatePolicy.developer(), context -> (message, local) -> {
                                if ("NEW".equals(message)) {
                                    currentMutations.incrementAndGet();
                                    replacementReceived.countDown();
                                }
                            });
                    try {
                        actor42.ready().get(5, TimeUnit.SECONDS);
                        actor42.send("NEW");
                        require(replacementReceived.await(5, TimeUnit.SECONDS),
                                "replacement must receive its own mailbox message");
                        require(currentMutations.get() == 1, "replacement state changed once");
                        require(staleMutations.get() == 0, "old state never mutated after takeover");
                    } finally {
                        actor42.cancel();
                        require(actor42.awaitTermination(5, TimeUnit.SECONDS),
                                "replacement actor must retire before storage closes");
                    }
                }
            } finally {
                unblock.countDown();
                actor41.cancel();
            }
        }
        System.out.println("KAFKA_M6_REAL_ACTORCELL_RUST_FSYNC_TAKEOVER=EXECUTED_PASS "
                + "old_stale_mail=0 replacement_mail=1 fsync_ambiguous_record=RECOVERED "
                + "duplicate_actor_owner=REJECTED lifetime_finalization=VERIFIED");
    }
}
