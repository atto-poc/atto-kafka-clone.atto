import dev.oreslang.runtime.ActorRuntime;
import dev.oreslang.runtime.SupervisorStorageEpochAuthority;
import java.io.IOException;

/**
 * Experimental compiler-runtime HOST/CONTROL adapter for the real Atto guest.
 * The actual ActorRuntime.ActorSupervisor mints and validates activation
 * capabilities; Rust fsyncs its authoritative generation ledger before READY.
 * Not yet source-level "define supervisor" lowering or actor-owned async I/O.
 *
 * This class is intentionally compiled ONLY with the pinned compiler classes,
 * never used for the host-only Java fake-actor test.
 */
public final class KafkaRuntimeSupervisorMain {
    private KafkaRuntimeSupervisorMain() { }

    private static final class Admission implements KafkaAttoTcpBridge.SupervisorHooks {
        private final ActorRuntime runtime;
        private final ActorRuntime.ActorSupervisor owner;
        private SupervisorStorageEpochAuthority authority;
        private SupervisorStorageEpochAuthority.Activation active;

        Admission(ActorRuntime runtime) {
            this.runtime = runtime;
            owner = runtime.createSupervisor();
        }

        @Override public void bind(KafkaAttoTcpBridge.Disk disk) throws IOException {
            if (authority != null)
                throw new IllegalStateException("supervisor authority already bound");
            authority = owner.registerStoragePartition("kafka/events/0",
                    new SupervisorStorageEpochAuthority.DurableGenerationStore() {
                        @Override public long currentGeneration() {
                            return disk.currentGeneration();
                        }
                        @Override public long reserveAndSyncNext(long expected, String token) {
                            return disk.fence(token, expected);
                        }
                    });
            // Blocking ledger fsync and minted ticket occur under the real
            // runtime-supervisor gate, before the guest receives BIND/READY.
            active = authority.activate();
            if (!active.authority().equals(disk.authority()))
                throw new SecurityException("runtime/disk supervisor authority mismatch");
            System.err.println("ATTO_KAFKA_RUNTIME_SUPERVISOR_GENERATION="
                    + active.generation());
        }

        @Override public KafkaAttoTcpBridge.CommitGuard beginIo() {
            if (authority == null || active == null)
                throw new SecurityException("Kafka supervisor has no active generation");
            var pending = authority.beginIo(active);
            return new KafkaAttoTcpBridge.CommitGuard() {
                @Override public boolean enqueueCommit(Runnable enqueueOnly) {
                    return authority.enqueueCommitIfCurrent(pending, enqueueOnly);
                }
                @Override public boolean dispatchIfCurrent(Runnable actorIngressOnly) {
                    return authority.dispatchCommitIfCurrent(pending, actorIngressOnly);
                }
                @Override public void close() { pending.close(); }
            };
        }

        @Override public void close() {
            if (authority != null) {
                authority.close();
                authority = null;
                active = null;
            }
        }
    }

    public static void main(String[] args) throws Exception {
        try (ActorRuntime runtime = new ActorRuntime()) {
            KafkaAttoTcpBridge.run(args, new Admission(runtime));
        }
    }
}
