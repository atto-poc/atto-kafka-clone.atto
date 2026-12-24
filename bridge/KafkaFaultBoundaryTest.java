import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Test-only protocol+disk fault boundary runner. This is NOT a Kafka broker.
 * Run against either KafkaBridgeHostTest (HOST_ONLY) or a real compiled
 * AttoKafkaGuestMain process supplied after --real-atto. Exactly the same
 * production bridge Guest and ATK1 filesystem adapter execute in both modes.
 *
 * No production CLI flags, env vars or JVM properties enable these hooks.
 */
public final class KafkaFaultBoundaryTest {
    private static int assertions;
    private static final HexFormat HEX = HexFormat.of();
    private KafkaFaultBoundaryTest() { }

    private static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
        assertions++;
    }

    @FunctionalInterface interface Checked { void run() throws Exception; }

    private static void fails(Checked action, String what) throws Exception {
        try {
            action.run();
        } catch (IOException expected) {
            check(expected.getMessage() != null, "error detail: " + what);
            return;
        }
        throw new AssertionError("unexpected success: " + what);
    }

    private static byte[] golden() throws IOException {
        return HEX.parseHex(Files.readString(
                Path.of("fixtures/kafka_magic2_one_record.hex")).trim());
    }

    private static void boundary(Path parent, List<String> command,
                                 PartitionDiskLog.FaultPoint failAt,
                                 byte[] batch) throws Exception {
        Path dir = parent.resolve(failAt.toString().toLowerCase());
        AtomicInteger hits = new AtomicInteger();
        PartitionDiskLog.FailureHook injected = point -> {
            if (point == failAt) {
                hits.incrementAndGet();
                throw new IOException("INJECTED_" + point);
            }
        };

        try (KafkaAttoTcpBridge.Guest guest =
                     new KafkaAttoTcpBridge.Guest(command, dir, injected)) {
            // Lease must be exclusive from the moment actor durability is pinned.
            fails(() -> PartitionDiskLog.open(dir), "second owner rejected");
            fails(() -> guest.append(batch), "no Kafka ACK after " + failAt);
            check(hits.get() == 1, "exactly one injected event " + failAt);
            fails(() -> guest.append(batch), "poisoned actor/transport rejects retry");
        }

        // A torn record must never be silently discarded or exposed by replay.
        if (failAt == PartitionDiskLog.FaultPoint.AFTER_HEADER_WRITE) {
            fails(() -> PartitionDiskLog.open(dir),
                    "corrupt tail after injected header-only write");
            System.out.println("FAULT_BOUNDARY=PASS phase=" + failAt
                    + " result=FAIL_CLOSED_CORRUPT_TAIL no_ack=PASS");
            return;
        }

        // BEFORE_WRITE and AFTER_PREPARE never physically wrote a record.
        // AFTER_PAYLOAD_WRITE simulated an error before fsync, but normal
        // process shutdown can still leave a fully written record visible.
        // Do NOT equate visibility here with proof of power-loss durability.
        long expected = switch (failAt) {
            case AFTER_PREPARE, BEFORE_WRITE -> 0;
            case AFTER_PAYLOAD_WRITE, AFTER_FSYNC, BEFORE_COMMIT, AFTER_COMMIT -> 1;
            case AFTER_HEADER_WRITE -> throw new AssertionError("handled above");
        };

        try (KafkaAttoTcpBridge.Guest recovered =
                     new KafkaAttoTcpBridge.Guest(command, dir)) {
            check(recovered.highWatermark() == expected,
                    "replay high watermark " + failAt);
            KafkaAttoTcpBridge.Guest.Window w = recovered.fetchWindow(0, 4096);
            check(!w.outOfRange() && w.highWatermark() == expected,
                    "actor high watermark matches physical recovery");
            check(w.batches().size() == expected, "no duplicate recovered record");
            if (expected == 1) {
                check(Arrays.equals(w.batches().get(0), batch),
                        "exact Kafka bytes replayed after fsync or full write");
            }
            check(recovered.append(batch) == expected,
                    "new actor reserves next contiguous offset after restart");
            check(recovered.highWatermark() == expected + 1,
                    "no phantom/duplicated actor COMMIT");
        }

        System.out.println("FAULT_BOUNDARY=PASS phase=" + failAt
                + " replay_records=" + expected + " no_ack=PASS"
                + " next_offset=" + (expected + 1));
    }

    private static void leaseDuringPhysicalWrite(Path parent, List<String> command,
                                                  byte[] batch) throws Exception {
        Path dir = parent.resolve("quiesce");
        CountDownLatch inDiskWrite = new CountDownLatch(1);
        CountDownLatch finishDiskWrite = new CountDownLatch(1);
        PartitionDiskLog.FailureHook gate = phase -> {
            if (phase == PartitionDiskLog.FaultPoint.AFTER_PAYLOAD_WRITE) {
                inDiskWrite.countDown();
                try {
                    if (!finishDiskWrite.await(5, TimeUnit.SECONDS))
                        throw new IOException("test disk write gate timeout");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("test disk task interrupted", interrupted);
                }
            }
        };
        try (KafkaAttoTcpBridge.Guest guest =
                     new KafkaAttoTcpBridge.Guest(command, dir, gate);
             ExecutorService tasks = Executors.newSingleThreadExecutor()) {
            Future<Long> append = tasks.submit(() -> guest.append(batch));
            try {
                check(inDiskWrite.await(5, TimeUnit.SECONDS),
                        "disk future reached deterministic blocked boundary");
                fails(() -> PartitionDiskLog.open(dir),
                        "no second disk owner while fsync task active");
            } finally {
                finishDiskWrite.countDown();
            }
            check(append.get(8, TimeUnit.SECONDS) == 0,
                    "actor acknowledged only after disk gate released and fsync");
            check(guest.highWatermark() == 1, "quiesced commit visible");
        }
        try (PartitionDiskLog reopened = PartitionDiskLog.open(dir)) {
            check(reopened.nextOffsetWitness() == 1,
                    "post-quiescence lease transferred safely");
        }
        System.out.println("FAULT_DISK_LEASE_QUIESCENCE=PASS");
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 0) throw new IllegalArgumentException(
                "usage: --java-double | --real-atto <guest executable argv...>");
        List<String> command = new ArrayList<>();
        String mode;
        if (args[0].equals("--java-double") && args.length == 1) {
            mode = "JAVA_GUEST_DOUBLE";
            command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
            command.add("-cp");
            command.add(System.getProperty("java.class.path"));
            command.add("KafkaBridgeHostTest");
            command.add("test-guest-normal");
        } else if (args[0].equals("--real-atto") && args.length >= 2) {
            mode = "ATTO_REAL_GUEST";
            command.addAll(Arrays.asList(args).subList(1, args.length));
        } else {
            throw new IllegalArgumentException("invalid guest mode");
        }

        Path parent = Files.createTempDirectory("atto-kafka-fault-boundaries-");
        try {
            byte[] batch = golden();
            for (PartitionDiskLog.FaultPoint point :
                    PartitionDiskLog.FaultPoint.values()) {
                boundary(parent, command, point, batch);
            }
            leaseDuringPhysicalWrite(parent, command, batch);
            System.out.println("KAFKA_FAULT_BOUNDARIES=EXECUTED_PASS mode=" + mode
                    + " injection_phases=" + PartitionDiskLog.FaultPoint.values().length
                    + " assertions=" + assertions);
        } finally {
            try (var files = Files.walk(parent)) {
                for (Path path : files.sorted(java.util.Comparator.reverseOrder()).toList())
                    Files.deleteIfExists(path);
            }
        }
    }
}
