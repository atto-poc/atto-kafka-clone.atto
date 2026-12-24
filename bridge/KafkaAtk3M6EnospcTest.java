import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;

/**
 * Actual kernel ENOSPC on an isolated 8MiB Linux tmpfs and real Rust ATK3.
 * The guest is explicitly either a Java test double or compiled .atto actor.
 * Never enables the Rust test fault-injection feature.
 */
public final class KafkaAtk3M6EnospcTest {
    private static final HexFormat HEX = HexFormat.of();
    private static int assertions;
    private KafkaAtk3M6EnospcTest() {}

    private static void check(boolean result, String why) {
        if (!result) throw new AssertionError(why);
        assertions++;
    }
    private static byte[] batch() throws IOException {
        return HEX.parseHex(Files.readString(
                Path.of("fixtures/kafka_magic2_one_record.hex")).trim());
    }
    private static int boundary(int step) {
        for (int n = 1; n < 100; n++) {
            int spare = 4096 - ((n * step) % 4096);
            if (spare > 32 && spare < step) return n;
        }
        throw new AssertionError("cannot align log entry to a partial payload");
    }
    private static void fill(Path filler) throws IOException {
        byte[] page = new byte[4096];
        Arrays.fill(page, (byte) 0x5a);
        long bytes = 0;
        boolean enospc = false;
        try (OutputStream out = Files.newOutputStream(filler,
                StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            while (bytes <= 9L * 1024 * 1024) {
                try {
                    out.write(page);
                    bytes += page.length;
                } catch (IOException full) {
                    String why = String.valueOf(full.getMessage());
                    if (!why.contains("No space left on device")) throw full;
                    enospc = true;
                    break;
                }
            }
        }
        check(enospc, "test must cause actual kernel ENOSPC, not pretend fill");
        System.out.println("M6_JAVA_KERNEL_ENOSPC_FILL=PASS bytes=" + bytes);
    }
    public static void main(String[] args) throws Exception {
        if (args.length < 6 || !"--mount-root".equals(args[0]) ||
                !"--disk".equals(args[2]) || !"--guest".equals(args[4])) {
            throw new IllegalArgumentException(
                "--mount-root private-8MiB-tmpfs --disk release-Rust-bin --guest <actor...>");
        }
        Path mount = Path.of(args[1]).toRealPath();
        Path binary = Path.of(args[3]).toAbsolutePath().normalize();
        check(Files.isDirectory(mount) && Files.isRegularFile(binary),
                "disk executable and explicit mount required");
        List<String> command = new ArrayList<>(Arrays.asList(args).subList(5, args.length));
        String mode = command.contains("KafkaDurableGuestDouble")
                ? "JAVA_ACTOR_DOUBLE" : "ATTO_REAL_GUEST";
        Path caseDir = Files.createTempDirectory(mount, "m6-java-");
        Path dir = caseDir.resolve("partition");
        Path filler = caseDir.resolve("filler");
        byte[] original = batch();
        int entryBytes = 32 + original.length;
        int acknowledged = boundary(entryBytes);
        Path segment = dir.resolve("00000000000000000000.log");
        byte[] baseline;
        byte[] torn;

        KafkaAttoTcpBridge.Disk disk = new KafkaAttoTcpBridge.Disk(
                binary.toString(), dir.toString());
        try (KafkaAttoTcpBridge.Guest actor =
                     new KafkaAttoTcpBridge.Guest(command, disk)) {
            check(disk.epoch() == 1, "first supervisor activation");
            for (int offset = 0; offset < acknowledged; offset++) {
                check(actor.append(original) == offset,
                        "actor-owned offset acknowledged only after Rust fsync");
            }
            check(actor.watermark() == acknowledged, "acknowledged actor watermark");
            baseline = Files.readAllBytes(segment);
            check(baseline.length == acknowledged * entryBytes, "baseline log bytes");

            fill(filler);
            try {
                long response = actor.append(original);
                throw new AssertionError("false Kafka ACK after ENOSPC: " + response);
            } catch (IOException expected) {
                check(expected.getMessage() != null, "bridge rejected actual disk failure");
            }
        } finally {
            disk.close();
            Files.deleteIfExists(filler);
        }
        torn = Files.readAllBytes(segment);
        check(torn.length > baseline.length && torn.length < baseline.length + entryBytes,
                "real ENOSPC must cut payload within physical log frame");
        check(Arrays.equals(Arrays.copyOf(torn, baseline.length), baseline),
                "all previously acknowledged bytes remain unchanged");
        try {
            try (KafkaAttoTcpBridge.Disk mustRefuse = new KafkaAttoTcpBridge.Disk(
                    binary.toString(), dir.toString())) { }
            throw new AssertionError("corrupt ATK3 must fail closed, not invent an ACK");
        } catch (IOException expected) {
            check(expected.getMessage() != null, "strict startup rejection");
        }
        check(Arrays.equals(Files.readAllBytes(segment), torn),
                "uncertain incomplete record must not be truncated");
        // No cleanup on a failed assertion until the isolated filesystem is
        // unmounted by the owning CI shell. Never remove the mount itself.
        try (var paths = Files.walk(caseDir)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList())
                Files.deleteIfExists(path);
        }
        System.out.println("M6_JAVA_REAL_ENOSPC_ATK3=EXECUTED_PASS guest=" + mode
                + " prior_acks=" + acknowledged + " torn_bytes="
                + (torn.length - baseline.length) + " checks=" + assertions);
    }
}
