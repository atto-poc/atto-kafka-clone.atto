import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public final class PartitionDiskLogTest {
    private static int assertions;
    private static final HexFormat HEX = HexFormat.of();
    private PartitionDiskLogTest() { }

    private static void check(boolean yes, String why) {
        if (!yes) throw new AssertionError(why);
        assertions++;
    }

    private static byte[] sample() throws IOException {
        return HEX.parseHex(Files.readString(Path.of("fixtures/kafka_magic2_one_record.hex")).trim());
    }

    private static void reject(IoCall action, String why) throws Exception {
        try {
            action.run();
        } catch (IOException expected) {
            assertions++;
            return;
        }
        throw new AssertionError("accepted " + why);
    }

    @FunctionalInterface interface IoCall { void run() throws Exception; }

    private static Path segment(Path dir) throws IOException {
        try (var names = Files.list(dir)) {
            return names.filter(p -> p.toString().endsWith(".seg"))
                    .sorted().findFirst().orElseThrow();
        }
    }

    private static void durableRestartAndRotation(Path parent) throws Exception {
        byte[] sample = sample();
        Path dir = parent.resolve("rotation");
        // Tiny segments to force rotation and verify segment boundary continuity.
        try (PartitionDiskLog log = PartitionDiskLog.open(dir, 256)) {
            for (int i = 0; i < 125; i++) {
                log.append(i, sample);
            }
            check(log.nextOffsetWitness() == 125, "on-disk continuity witness");
            reject(() -> log.append(124, sample), "duplicate actor generation/offset");
            reject(() -> log.append(126, sample), "offset hole");
            reject(() -> PartitionDiskLog.open(dir), "concurrent lease");
        }
        try (var segments = Files.list(dir)) {
            check(segments.filter(p -> p.toString().endsWith(".seg")).count() > 1,
                    "rotated segments exist");
        }
        try (PartitionDiskLog recovered = PartitionDiskLog.open(dir, 256)) {
            check(recovered.nextOffsetWitness() == 125, "restart retained all offsets");
            AtomicInteger count = new AtomicInteger();
            recovered.replay((offset, bytes) -> {
                check(offset == count.get(), "replay actor ordinal matches physical sequence");
                check(Arrays.equals(bytes, sample), "bytes survive restart");
                count.incrementAndGet();
            });
            check(count.get() == 125, "replay exact count");
            recovered.append(125, sample);
        }
        try (PartitionDiskLog again = PartitionDiskLog.open(dir, 256)) {
            check(again.nextOffsetWitness() == 126, "append after restart");
        }
    }

    private static void corruptionAndTorn(Path parent) throws Exception {
        byte[] sample = sample();
        Path corrupt = parent.resolve("crc");
        try (PartitionDiskLog log = PartitionDiskLog.open(corrupt, 256)) {
            log.append(0, sample);
        }
        try (FileChannel ch = FileChannel.open(segment(corrupt), StandardOpenOption.WRITE)) {
            ByteBuffer one = ByteBuffer.wrap(new byte[] { (byte) 0x55 });
            ch.write(one, 20 + 25); // mutate payload after append/fsync
            ch.force(true);
        }
        reject(() -> PartitionDiskLog.open(corrupt, 256), "corrupt post-fsync batch");
        Path torn = parent.resolve("torn");
        try (PartitionDiskLog log = PartitionDiskLog.open(torn, 256)) {
            log.append(0, sample);
        }
        Path tail = segment(torn);
        try (FileChannel ch = FileChannel.open(tail, StandardOpenOption.WRITE)) {
            ch.truncate(ch.size() - 1);
            ch.force(true);
        }
        reject(() -> PartitionDiskLog.open(torn, 256), "torn tail (never silently truncate)");
        Path badHeader = parent.resolve("header");
        try (PartitionDiskLog log = PartitionDiskLog.open(badHeader, 256)) {
            log.append(0, sample);
        }
        try (FileChannel ch = FileChannel.open(segment(badHeader), StandardOpenOption.WRITE)) {
            ch.write(ByteBuffer.wrap(new byte[] {0}), 0);
            ch.force(true);
        }
        reject(() -> PartitionDiskLog.open(badHeader, 256), "corrupt entry magic");
    }

    private static void unsafePathsAndQuotas(Path parent) throws Exception {
        byte[] sample = sample();
        Path victim = parent.resolve("victim");
        Files.createDirectory(victim);
        Path symbolic = parent.resolve("symlink");
        try {
            Files.createSymbolicLink(symbolic, victim);
            reject(() -> PartitionDiskLog.open(symbolic, 256), "symlink directory");
        } catch (UnsupportedOperationException | java.nio.file.FileSystemException denied) {
            // Host filesystem doesn't support test symlinks; Linux CI does.
        }
        Path unsafe = parent.resolve("lease");
        Files.createDirectory(unsafe);
        Files.createSymbolicLink(unsafe.resolve("partition.lock"), parent.resolve("missing"));
        reject(() -> PartitionDiskLog.open(unsafe, 256), "symlink lease");
        Path logPath = parent.resolve("limits");
        try (PartitionDiskLog log = PartitionDiskLog.open(logPath, 256)) {
            reject(() -> log.append(0, new byte[61]), "invalid Kafka CRC");
            reject(() -> log.append(0, new byte[PartitionDiskLog.MAX_BATCH + 1]),
                    "overlarge batch");
            log.append(0, sample);
            reject(() -> log.append(0, sample), "duplicate");
        }
        // Inject an alien file: directory must not silently ignore unknown data.
        Path alien = logPath.resolve("unknown.seg.tmp");
        Files.writeString(alien, "unexpected");
        reject(() -> PartitionDiskLog.open(logPath, 256), "unknown file");
    }

    public static void main(String[] args) throws Exception {
        Path temp = Files.createTempDirectory("atto-kafka-durability-");
        try {
            durableRestartAndRotation(temp);
            corruptionAndTorn(temp);
            unsafePathsAndQuotas(temp);
            System.out.println("JAVA_DURABLE_SEGMENTS=PASS assertions=" + assertions
                    + " ATTO_GUEST=NOT_EXECUTED fsync=every_append");
        } finally {
            // Test-created scratch directory only; do not recursively follow links.
            try (var paths = Files.walk(temp)) {
                for (Path p : paths.sorted(java.util.Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(p);
                }
            }
        }
    }
}
