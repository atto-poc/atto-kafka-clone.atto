import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * TEST-ONLY ATK3 fault runner against the actual KafkaAttoTcpBridge Guest:
 * production Rust Log, production actor PREPARE/COMMIT and disk IPC.
 * With --real-atto the supplied guest command MUST execute a compiled Atto
 * actor. With --java-double, results remain HOST_ONLY.
 *
 * The Rust faulting binary must be explicitly compiled with Cargo
 * --features fault-injection. A normal release binary ignores the test env.
 */
public final class KafkaAtk3FaultBoundaryTest {
    private static final HexFormat HEX = HexFormat.of();
    private static int assertions;
    private KafkaAtk3FaultBoundaryTest() { }

    private static void check(boolean condition, String why) {
        if (!condition) throw new AssertionError(why);
        assertions++;
    }

    @FunctionalInterface interface Call { void run() throws Exception; }
    private static void expectFailure(Call call, String why) throws Exception {
        try {
            call.run();
        } catch (IOException expected) {
            check(expected.getMessage() != null, "error details " + why);
            return;
        }
        throw new AssertionError("unexpected successful ACK: " + why);
    }

    private static byte[] golden() throws IOException {
        return HEX.parseHex(Files.readString(
                Path.of("fixtures/kafka_magic2_one_record.hex")).trim());
    }

    private static final String[] PHASES = {
            "AFTER_PREPARE", "BEFORE_ROTATE", "AFTER_ROTATE",
            "BEFORE_WRITE", "AFTER_HEADER_WRITE", "AFTER_PAYLOAD_WRITE",
            "AFTER_LOG_FSYNC", "AFTER_INDEX_WRITE", "AFTER_INDEX_FSYNC",
            "BEFORE_COMMIT", "AFTER_COMMIT"
    };
    private static KafkaAttoTcpBridge.GuestFault javaFault(String phase) {
        return switch (phase) {
            case "AFTER_PREPARE" -> KafkaAttoTcpBridge.GuestFault.AfterPrepare;
            case "BEFORE_COMMIT" -> KafkaAttoTcpBridge.GuestFault.BeforeCommit;
            case "AFTER_COMMIT" -> KafkaAttoTcpBridge.GuestFault.AfterCommit;
            default -> null;
        };
    }

    private static void phase(String name, Path temp, String diskBinary,
                              List<String> command, byte[] batch) throws Exception {
        Path dir = temp.resolve(name.toLowerCase(java.util.Locale.ROOT));
        KafkaAttoTcpBridge.GuestFault target = javaFault(name);
        String nativeFault = target == null ? name : null;
        AtomicInteger fired = new AtomicInteger();

        KafkaAttoTcpBridge.Disk disk = new KafkaAttoTcpBridge.Disk(
                diskBinary, dir.toAbsolutePath().toString(), nativeFault);
        long oldEpoch = disk.epoch();
        check(oldEpoch > 0, "new supervisor activation epoch");
        try (KafkaAttoTcpBridge.Guest guest = new KafkaAttoTcpBridge.Guest(
                command, disk, point -> {
                    if (point == target) {
                        fired.incrementAndGet();
                        throw new IOException("INJECTED_ACTOR_BOUNDARY_" + point);
                    }
                })) {
            check(guest.watermark() == 0, "fresh actor offset zero");
            expectFailure(() -> guest.append(batch), "no ACK after " + name);
            if (target != null) check(fired.get() == 1, "one actor phase injection");
            expectFailure(() -> guest.append(batch), "poisoned guest cannot retry after " + name);
        } finally {
            disk.close();
        }

        if (name.equals("AFTER_HEADER_WRITE")) {
            Path segment = dir.resolve("00000000000000000000.log");
            byte[] uncertain = Files.readAllBytes(segment);
            check(uncertain.length == 32, "complete header, no payload");
            expectFailure(() -> {
                KafkaAttoTcpBridge.Disk bad = new KafkaAttoTcpBridge.Disk(
                        diskBinary, dir.toAbsolutePath().toString());
                bad.close();
            }, "torn ATK3 segment refused before actor/listener startup");
            check(Arrays.equals(uncertain, Files.readAllBytes(segment)),
                    "never silently truncate uncertain bytes");
            System.out.println("ATK3_REAL_FAULT=PASS phase=" + name
                    + " result=FAIL_CLOSED_TORN_TAIL no_ack=true");
            return;
        }

        long expected = switch (name) {
            case "AFTER_PREPARE", "BEFORE_ROTATE", "AFTER_ROTATE", "BEFORE_WRITE" -> 0;
            default -> 1;
        };
        try (KafkaAttoTcpBridge.Disk recoveredDisk = new KafkaAttoTcpBridge.Disk(
                    diskBinary, dir.toAbsolutePath().toString());
             KafkaAttoTcpBridge.Guest fresh = new KafkaAttoTcpBridge.Guest(
                    command, recoveredDisk)) {
            check(recoveredDisk.epoch() == oldEpoch + 1,
                    "new actor activation must advance durable epoch after " + name);
            check(fresh.watermark() == expected,
                    "Atto restored physical committed high watermark for " + name);
            List<byte[]> restored = fresh.range(0, 4096, expected);
            check(restored.size() == expected, "no phantom or duplicate recovered records");
            if (expected == 1)
                check(Arrays.equals(restored.get(0), batch), "byte-exact replay");
            long offset = fresh.append(batch);
            check(offset == expected, "next Atto-assigned offset after restart");
            check(fresh.watermark() == expected + 1,
                    "new actor commit after recovery only");
        }
        System.out.println("ATK3_REAL_FAULT=PASS phase=" + name
                + " recovered=" + expected + " no_ack=true next=" + (expected + 1));
    }

    private static void exclusiveLease(Path temp, String diskBinary) throws Exception {
        Path dir = temp.resolve("lease");
        try (KafkaAttoTcpBridge.Disk owner = new KafkaAttoTcpBridge.Disk(
                    diskBinary, dir.toAbsolutePath().toString())) {
            expectFailure(() -> {
                KafkaAttoTcpBridge.Disk second = new KafkaAttoTcpBridge.Disk(
                        diskBinary, dir.toAbsolutePath().toString());
                second.close();
            }, "exclusive Rust OS writer lease");
            check(owner.next() == 0, "first owner remains valid");
            check(owner.epoch() == 1, "first supervisor activation starts at epoch 1");
        }
        try (KafkaAttoTcpBridge.Disk next = new KafkaAttoTcpBridge.Disk(
                diskBinary, dir.toAbsolutePath().toString())) {
            check(next.next() == 0, "lease released after process quiescence");
            check(next.epoch() == 2, "new supervisor advances durable epoch after lease release");
        }
        System.out.println("ATK3_EXCLUSIVE_WRITER_LEASE=PASS");
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 4 || !args[0].equals("--disk")
                || !args[2].equals("--guest")) {
            throw new IllegalArgumentException(
                    "usage: --disk /absolute/fault-built-rust-primitive --guest <actor-command...>");
        }
        String binary = Path.of(args[1]).toAbsolutePath().normalize().toString();
        List<String> command = new ArrayList<>(Arrays.asList(args).subList(3, args.length));
        if (command.isEmpty() || !Files.isRegularFile(Path.of(binary)))
            throw new IllegalArgumentException("missing test disk binary or guest command");
        String mode = command.contains("KafkaDurableGuestDouble")
                ? "JAVA_GUEST_DOUBLE" : "ATTO_REAL_GUEST";
        Path scratch = Files.createTempDirectory("atto-kafka-atk3-faults-");
        try {
            byte[] batch = golden();
            for (String phase : PHASES) phase(phase, scratch, binary, command, batch);
            exclusiveLease(scratch, binary);
            System.out.println("ATK3_FAULT_BOUNDARIES=EXECUTED_PASS guest=" + mode
                    + " phases=" + PHASES.length + " assertions=" + assertions);
        } finally {
            try (var walk = Files.walk(scratch)) {
                for (Path file : walk.sorted(java.util.Comparator.reverseOrder()).toList())
                    Files.deleteIfExists(file);
            }
        }
    }
}
