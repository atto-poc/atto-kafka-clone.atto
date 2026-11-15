import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.util.EnumSet;
import java.util.List;

public final class KafkaSegmentJournalTest {
    private static int checks;
    @FunctionalInterface private interface Checked { void run() throws Exception; }
    private static void ok(boolean b, String why) {
        if (!b) throw new AssertionError(why);
        checks++;
    }
    private static void reject(Checked action, String why) throws Exception {
        try { action.run(); }
        catch (IOException expected) { checks++; return; }
        throw new AssertionError("expected journal rejection: " + why);
    }
    private static Path directory() throws IOException {
        Path dir = Files.createTempDirectory("atto-kafka-journal-");
        Files.setPosixFilePermissions(dir, EnumSet.of(
                PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE,
                PosixFilePermission.OWNER_EXECUTE));
        return dir;
    }
    private static void destroy(Path dir) throws IOException {
        try (var entries = Files.list(dir)) {
            for (Path path : entries.toList()) Files.delete(path);
        }
        Files.delete(dir);
    }
    private static byte[] batch() {
        return KafkaPartitionReferenceTest.batch();
    }
    private static void overwrite(Path path, long at, byte value) throws IOException {
        try (FileChannel f = FileChannel.open(path, StandardOpenOption.WRITE)) {
            f.write(ByteBuffer.wrap(new byte[] {value}), at);
            f.force(true);
        }
    }
    public static void main(String[] args) throws Exception {
        Path dir = directory();
        try {
            byte[] input = batch();
            long committed;
            try (KafkaSegmentJournal journal = KafkaSegmentJournal.open(dir)) {
                ok(journal.append(input) == 0L, "first durable model offset");
                ok(journal.append(input) == 1L, "second durable model offset");
                ok(journal.nextOffset() == 2, "next offset assigned by journal owner");
                committed = journal.committedOffset();
                ok(KafkaSegmentJournal.open(dir) == null, "unreachable");
            } catch (IOException expectedLease) {
                // The second open while the first still holds the lock MUST fail.
                checks++;
            }
            try (KafkaSegmentJournal journal = KafkaSegmentJournal.open(dir)) {
                List<byte[]> batches = journal.snapshot();
                ok(batches.size() == 2, "two committed records recovered");
                ok(ByteBuffer.wrap(batches.get(1)).getLong(0) == 1L, "recovered offset continuity");
                batches.get(0)[0] ^= 1;
                ok(ByteBuffer.wrap(journal.snapshot().get(0)).getLong(0) == 0L,
                        "snapshot cannot mutate owner data");
                ok(journal.committedOffset() == committed, "manifest survived reopen");
            }
            try (FileChannel log = FileChannel.open(dir.resolve(KafkaSegmentJournal.LOG_NAME),
                    StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
                log.write(ByteBuffer.wrap(new byte[] {1, 2, 3, 4, 5, 6}));
                log.force(true);
            }
            Files.write(dir.resolve(KafkaSegmentJournal.META_NAME + ".tmp"), new byte[] {99});
            try (KafkaSegmentJournal journal = KafkaSegmentJournal.open(dir)) {
                ok(journal.nextOffset() == 2, "unconfirmed bytes never replay");
                ok(journal.committedOffset() == committed, "tail never advances manifest");
                ok(!Files.exists(dir.resolve(KafkaSegmentJournal.META_NAME + ".tmp")),
                        "discard leftover temporary manifest after validation");
                reject(() -> journal.append(new byte[KafkaSegmentJournal.MAX_RECORD_BYTES + 1]),
                        "oversize batch");
                ok(journal.nextOffset() == 2, "preflight rejection is nonmutating");
                Files.write(dir.resolve(KafkaSegmentJournal.META_NAME + ".tmp"), new byte[] {12});
                reject(() -> journal.append(batch()), "manifest temp collision");
                reject(() -> journal.append(batch()), "poisoned writer denies retry");
            }
            try (KafkaSegmentJournal journal = KafkaSegmentJournal.open(dir)) {
                ok(journal.nextOffset() == 2, "crash-simulated append not promoted");
                ok(journal.append(batch()) == 2L, "reopen permits fresh committed append");
            }
            overwrite(dir.resolve(KafkaSegmentJournal.LOG_NAME), 14, (byte) 33);
            reject(() -> { try (KafkaSegmentJournal ignored = KafkaSegmentJournal.open(dir)) { } },
                    "committed corruption must fail closed");
        } finally {
            destroy(dir);
        }
        Path truncated = directory();
        try {
            try (KafkaSegmentJournal journal = KafkaSegmentJournal.open(truncated)) {
                journal.append(batch());
            }
            try (FileChannel f = FileChannel.open(truncated.resolve(KafkaSegmentJournal.LOG_NAME),
                    StandardOpenOption.WRITE)) {
                f.truncate(f.size() - 1);
            }
            reject(() -> { try (KafkaSegmentJournal ignored = KafkaSegmentJournal.open(truncated)) { } },
                    "truncated committed prefix");
        } finally {
            destroy(truncated);
        }
        Path invalidMeta = directory();
        try {
            try (KafkaSegmentJournal journal = KafkaSegmentJournal.open(invalidMeta)) {
                journal.append(batch());
            }
            overwrite(invalidMeta.resolve(KafkaSegmentJournal.META_NAME), 12, (byte) 33);
            reject(() -> { try (KafkaSegmentJournal ignored = KafkaSegmentJournal.open(invalidMeta)) { } },
                    "tampered manifest");
        } finally {
            destroy(invalidMeta);
        }
        System.out.println("KAFKA_SEGMENT_JOURNAL_HOST_ONLY=PASS checks=" + checks
                + " ATTO_GUEST=NOT_EXECUTED");
    }
}
