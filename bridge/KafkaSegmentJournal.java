import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.zip.CRC32C;

/**
 * Independent bounded Java disk oracle. NOT a native Atto partition, Kafka
 * server, or an implementation of Atto DurableStore. Never wire its results
 * directly to the native actor's acknowledgments.
 */
public final class KafkaSegmentJournal implements AutoCloseable {
    public static final int MAX_RECORD_BYTES = 64 * 1024;
    public static final long MAX_LOG_BYTES = 16L * 1024 * 1024;
    public static final int MAX_RECORDS = 4096;
    public static final String LOG_NAME = "segment.log";
    public static final String META_NAME = "segment.meta";
    private static final byte[] LOG_MAGIC = "AKSEG001".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
    private static final byte[] META_MAGIC = "AKMETA01".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
    private static final int META_LEN = 20;
    private final Path dir;
    private final FileChannel journal;
    private final FileChannel leaseChannel;
    private final FileLock lease;
    private final ArrayList<byte[]> records;
    private long committed;
    private boolean poisoned;

    private KafkaSegmentJournal(Path dir, FileChannel journal, FileChannel leaseChannel,
                                FileLock lease, ArrayList<byte[]> records, long committed) {
        this.dir = dir;
        this.journal = journal;
        this.leaseChannel = leaseChannel;
        this.lease = lease;
        this.records = records;
        this.committed = committed;
    }

    private static IOException invalid(String msg) { return new IOException(msg); }

    private static void checkRegularOrMissing(Path path) throws IOException {
        if (Files.exists(path, LinkOption.NOFOLLOW_LINKS)
                && !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            throw invalid("journal path must be a regular file, not a link: " + path.getFileName());
        }
    }

    private static void directorySync(Path dir) throws IOException {
        try (FileChannel channel = FileChannel.open(dir, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private static void writeFully(FileChannel f, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            if (f.write(buffer) <= 0) throw invalid("short journal write");
        }
    }

    private static void readFully(FileChannel f, long offset, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            int n = f.read(buffer, offset);
            if (n <= 0) throw new EOFException("truncated committed journal");
            offset += n;
        }
        buffer.flip();
    }

    private static int crc(byte[] raw) {
        CRC32C crc = new CRC32C();
        crc.update(raw, 0, raw.length);
        return (int) crc.getValue();
    }

    private static byte[] manifest(long at) {
        ByteBuffer b = ByteBuffer.allocate(META_LEN).order(ByteOrder.BIG_ENDIAN);
        b.put(META_MAGIC).putLong(at);
        b.putInt(crc(Arrays.copyOf(b.array(), 16)));
        return b.array();
    }

    private static long checkedManifest(Path path) throws IOException {
        if (Files.size(path) != META_LEN) throw invalid("manifest size invalid");
        byte[] raw = Files.readAllBytes(path);
        if (raw.length != META_LEN || !Arrays.equals(Arrays.copyOf(raw, 8), META_MAGIC)
                || crc(Arrays.copyOf(raw, 16)) != ByteBuffer.wrap(raw, 16, 4).getInt()) {
            throw invalid("untrusted journal manifest");
        }
        long at = ByteBuffer.wrap(raw, 8, 8).getLong();
        if (at < 8 || at > MAX_LOG_BYTES) throw invalid("manifest offset out of bounds");
        return at;
    }

    private static void validateBatch(byte[] data, long expectedOffset) throws IOException {
        if (data.length == 0 || data.length > MAX_RECORD_BYTES) throw invalid("batch size");
        List<KafkaWire.Batch> batches = KafkaWire.parseBatches(data);
        if (batches.size() != 1 || batches.get(0).recordCount() != 1
                || batches.get(0).lastOffsetDelta() != 0
                || batches.get(0).baseOffset() != expectedOffset
                || batches.get(0).producerId() != -1
                || (batches.get(0).attributes() & 0x37) != 0) {
            throw invalid("unsupported or discontinuous batch");
        }
    }

    public static KafkaSegmentJournal open(Path dir) throws IOException {
        if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) {
            throw invalid("journal directory must exist and not be a symlink");
        }
        // Trusted local parent directory; advisory lock is NOT a sandbox.
        try {
            Set<PosixFilePermission> allowed = EnumSet.of(PosixFilePermission.OWNER_READ,
                    PosixFilePermission.OWNER_WRITE, PosixFilePermission.OWNER_EXECUTE);
            if (!allowed.containsAll(Files.getPosixFilePermissions(dir, LinkOption.NOFOLLOW_LINKS))
                    || !allowed.equals(Files.getPosixFilePermissions(dir, LinkOption.NOFOLLOW_LINKS))) {
                throw invalid("journal directory must have mode 0700");
            }
        } catch (UnsupportedOperationException ignored) {
            // Non-POSIX platforms require an independent private-directory gate.
            throw invalid("POSIX private-directory check unavailable");
        }
        Path lock = dir.resolve("segment.lock");
        Path log = dir.resolve(LOG_NAME);
        Path meta = dir.resolve(META_NAME);
        Path temp = dir.resolve(META_NAME + ".tmp");
        for (Path p : List.of(lock, log, meta, temp)) checkRegularOrMissing(p);
        FileChannel leaseChannel = null;
        FileLock lease = null;
        FileChannel file = null;
        try {
            leaseChannel = FileChannel.open(lock, StandardOpenOption.CREATE,
                    StandardOpenOption.READ, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
            try {
                lease = leaseChannel.tryLock();
            } catch (OverlappingFileLockException e) {
                throw invalid("journal already has an owner");
            }
            if (lease == null) throw invalid("journal already has an owner");
            boolean exists = Files.exists(log, LinkOption.NOFOLLOW_LINKS);
            if (exists != Files.exists(meta, LinkOption.NOFOLLOW_LINKS)) {
                throw invalid("partial journal initialization");
            }
            file = FileChannel.open(log, StandardOpenOption.CREATE,
                    StandardOpenOption.READ, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
            if (!exists) {
                writeFully(file, ByteBuffer.wrap(LOG_MAGIC));
                file.force(true);
                try (FileChannel m = FileChannel.open(meta, StandardOpenOption.CREATE_NEW,
                        StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
                    writeFully(m, ByteBuffer.wrap(manifest(8)));
                    m.force(true);
                }
                directorySync(dir);
            }
            long committed = checkedManifest(meta);
            if (file.size() < committed) throw invalid("missing committed journal bytes");
            byte[] magic = new byte[8];
            readFully(file, 0, ByteBuffer.wrap(magic));
            if (!Arrays.equals(magic, LOG_MAGIC)) throw invalid("journal magic mismatch");
            ArrayList<byte[]> records = new ArrayList<>();
            long pos = 8;
            while (pos < committed) {
                if (committed - pos < 8) throw invalid("partial committed record");
                ByteBuffer len = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN);
                readFully(file, pos, len);
                int size = len.getInt();
                if (size <= 0 || size > MAX_RECORD_BYTES || (long) size + 8 > committed - pos
                        || records.size() >= MAX_RECORDS) throw invalid("invalid committed record length");
                byte[] batch = new byte[size];
                readFully(file, pos + 4, ByteBuffer.wrap(batch));
                ByteBuffer digest = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN);
                readFully(file, pos + 4L + size, digest);
                byte[] payload = ByteBuffer.allocate(4 + size).putInt(size).put(batch).array();
                if (digest.getInt() != crc(payload)) throw invalid("committed journal CRC mismatch");
                validateBatch(batch, records.size());
                records.add(batch);
                pos += 8L + size;
            }
            if (file.size() > committed) {
                file.truncate(committed);
                file.force(true);
            }
            if (Files.exists(temp, LinkOption.NOFOLLOW_LINKS)) Files.delete(temp);
            directorySync(dir);
            return new KafkaSegmentJournal(dir, file, leaseChannel, lease, records, committed);
        } catch (IOException | RuntimeException failure) {
            if (file != null) try { file.close(); } catch (IOException ignored) { }
            if (lease != null) try { lease.release(); } catch (IOException ignored) { }
            if (leaseChannel != null) try { leaseChannel.close(); } catch (IOException ignored) { }
            throw failure;
        }
    }

    /**
     * Returns the offset ONLY after data fsync, checksummed manifest replacement,
     * and parent directory fsync. Failure poisons this writer until fresh replay.
     */
    public synchronized long append(byte[] input) throws IOException {
        if (poisoned) throw invalid("journal is poisoned; reopen and replay");
        if (input == null || records.size() >= MAX_RECORDS || input.length < 61
                || input.length > MAX_RECORD_BYTES) throw invalid("batch or record quota");
        byte[] owned = input.clone();
        ByteBuffer.wrap(owned).order(ByteOrder.BIG_ENDIAN).putLong(0, records.size());
        validateBatch(owned, records.size());
        long end = committed + 8L + owned.length;
        if (end > MAX_LOG_BYTES) throw invalid("journal bytes quota");
        poisoned = true;
        byte[] payload = ByteBuffer.allocate(4 + owned.length)
                .putInt(owned.length).put(owned).array();
        journal.position(committed);
        writeFully(journal, ByteBuffer.wrap(payload));
        writeFully(journal, ByteBuffer.allocate(4).putInt(crc(payload)).flip());
        journal.force(true);
        Path temp = dir.resolve(META_NAME + ".tmp");
        try (FileChannel f = FileChannel.open(temp, StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
            writeFully(f, ByteBuffer.wrap(manifest(end)));
            f.force(true);
        }
        Files.move(temp, dir.resolve(META_NAME), StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
        directorySync(dir);
        records.add(owned);
        committed = end;
        poisoned = false;
        return records.size() - 1L;
    }

    public synchronized long committedOffset() { return committed; }
    public synchronized long nextOffset() { return records.size(); }
    public synchronized List<byte[]> snapshot() {
        ArrayList<byte[]> copies = new ArrayList<>();
        for (byte[] batch : records) copies.add(batch.clone());
        return List.copyOf(copies);
    }
    @Override public void close() throws IOException {
        IOException error = null;
        try { journal.close(); } catch (IOException e) { error = e; }
        try { lease.release(); } catch (IOException e) { if (error == null) error = e; }
        try { leaseChannel.close(); } catch (IOException e) { if (error == null) error = e; }
        if (error != null) throw error;
    }
}
