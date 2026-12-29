import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Real Rust process and KafkaAttoTcpBridge cancellation test at physical
 * write -> fsync boundary. --guest may be actual compiled Atto actor or
 * explicitly labeled Java double. Never claim host-only is guest evidence.
 *
 * The fsync gate is available ONLY in a fault-injection compiled Rust binary.
 */
public final class KafkaAtk3M5CancellationTest {
    private static final HexFormat HEX = HexFormat.of();
    private static int checks;
    private KafkaAtk3M5CancellationTest() { }
    private static void check(boolean value, String message) {
        if (!value) throw new AssertionError(message);
        checks++;
    }
    @FunctionalInterface interface Operation { void run() throws Exception; }
    private static void fails(Operation call, String reason) throws Exception {
        try { call.run(); }
        catch (IOException expected) {
            check(expected.getMessage() != null, "rejection reason " + reason);
            return;
        }
        throw new AssertionError("unexpected successful operation: " + reason);
    }
    private static byte[] golden() throws IOException {
        return HEX.parseHex(Files.readString(
                Path.of("fixtures/kafka_magic2_one_record.hex")).trim());
    }
    public static void main(String[] args) throws Exception {
        if (args.length < 4 || !"--disk".equals(args[0]) || !"--guest".equals(args[2])) {
            throw new IllegalArgumentException(
                "usage --disk /absolute/test-rust-worker --guest <actor-command...>");
        }
        String rust = Path.of(args[1]).toAbsolutePath().normalize().toString();
        List<String> command = new ArrayList<>(Arrays.asList(args).subList(3, args.length));
        String mode = command.contains("KafkaDurableGuestDouble")
                ? "JAVA_ACTOR_DOUBLE" : "ATTO_REAL_GUEST";
        Path scratch = Files.createTempDirectory("atk3-m5-cancel-");
        Path dir = scratch.resolve("partition");
        Path gate = scratch.resolve("gate");
        Files.createDirectory(gate);
        KafkaAttoTcpBridge.Disk disk =
                new KafkaAttoTcpBridge.Disk(rust, dir.toAbsolutePath().toString(),
                        "BLOCK_BEFORE_LOG_FSYNC", gate.toAbsolutePath().toString());
        KafkaAttoTcpBridge.Guest actor = null;
        try (ExecutorService workers = Executors.newSingleThreadExecutor()) {
            actor = new KafkaAttoTcpBridge.Guest(command, disk);
            KafkaAttoTcpBridge.Guest guest = actor;
            check(disk.epoch() == 1, "first supervisor activation");
            Future<Long> write = workers.submit(() -> guest.append(golden()));

            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
            while (!Files.exists(gate.resolve("reached"))
                    && System.nanoTime() < end) {
                check(!write.isDone(), "append failed before physical boundary");
                Thread.sleep(15);
            }
            check(Files.exists(gate.resolve("reached")),
                    "actual Rust worker must reach pre-fsync test gate");
            check(!write.isDone(), "no Kafka ACK while physical fsync pending");
            fails(() -> {
                try (KafkaAttoTcpBridge.Disk contender =
                             new KafkaAttoTcpBridge.Disk(rust, dir.toAbsolutePath().toString())) { }
            }, "a second supervisor must not steal the active writer lease");
            check(!write.isDone(), "failed lease contender did not accidentally ACK");

            // A concurrent guest cancellation must terminate/quiesce the Rust
            // writer without waiting on the buffered IPC read monitor.
            long started = System.nanoTime();
            guest.close();
            check(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(6),
                    "cancellation bounded even while Rust worker was gated");
            try {
                long ack = write.get(5, TimeUnit.SECONDS);
                throw new AssertionError("false ACK from canceled old actor: " + ack);
            } catch (ExecutionException | CancellationException expected) {
                checks++;
            }
            check(!Files.exists(gate.resolve("release")),
                    "the write was never permitted to complete fsync");

            // Complete bytes may be visible in page cache despite no fsync:
            // this is an at-least-once ambiguity, NOT power-loss evidence.
            try (KafkaAttoTcpBridge.Disk replacement =
                         new KafkaAttoTcpBridge.Disk(rust, dir.toAbsolutePath().toString());
                 KafkaAttoTcpBridge.Guest newActor =
                         new KafkaAttoTcpBridge.Guest(command, replacement)) {
                check(replacement.epoch() == 2, "new activation must be strictly newer");
                check(newActor.watermark() == 1,
                        "replay complete unacknowledged bytes but never invent prior ACK");
                check(newActor.append(golden()) == 1,
                        "new Atto actor owns the next unique offset");
                check(newActor.watermark() == 2, "no old actor commit after cancellation");
            }
            System.out.println("M5_ATTO_SUPERVISOR_CANCEL=EXECUTED_PASS guest=" + mode
                    + " checks=" + checks + " no_old_ack=true lease_fenced=true");
        } finally {
            if (actor != null) actor.close();
            disk.close();
            try (var paths = Files.walk(scratch)) {
                for (Path path : paths.sorted(java.util.Comparator.reverseOrder()).toList())
                    Files.deleteIfExists(path);
            }
        }
    }
}
