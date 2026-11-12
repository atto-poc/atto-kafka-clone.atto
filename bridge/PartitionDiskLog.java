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
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.CRC32C;

/**
 * Narrow host filesystem syscall adapter; NOT a Java Kafka log/offset allocator.
 *
 * The Atto actor reserves each offset via PREPARE and decides visibility via
 * COMMIT after this adapter's fsync completes. The adapter independently
 * verifies that physical entries form a contiguous offset sequence.
 *
 * Physical format (big endian): 'ATK1' | offset:u64 | length:u32 |
 * CRC32C(offset||length||payload):u32 | Kafka magic-2 batch bytes.
 *
 * fsync-every-record is the ONLY supported durability policy. A torn entry
 * always fails closed, including at the end of the last segment: no assumption
 * that a torn acknowledged record was unacknowledged.
 */
public final class PartitionDiskLog implements AutoCloseable {
    public static final int MAX_BATCH = 64 * 1024;
    public static final int MAX_RECORDS = 100_000;
    public static final long MAX_LOG_BYTES = 256L * 1024 * 1024;
    public static final int DEFAULT_SEGMENT_BYTES = 1024 * 1024;
    private static final int MAGIC = 0x41544b31; // ATK1
    private static final int HEADER_BYTES = 20;
    private static final String LOCK_FILE = "partition.lock";

    @FunctionalInterface public interface Replay {
        void accept(long offset, byte[] kafkaBatch) throws IOException;
    }

    // Package-private, constructor-injected hooks are visible ONLY to the
    // Java test harness. No CLI flags, environment variables, or system
    // properties can enable fault injection in the production bridge.
    enum FaultPoint {
        AFTER_PREPARE, BEFORE_WRITE, AFTER_HEADER_WRITE, AFTER_PAYLOAD_WRITE,
        AFTER_FSYNC, BEFORE_COMMIT, AFTER_COMMIT
    }
    @FunctionalInterface interface FailureHook {
        void at(FaultPoint point) throws IOException;
    }
    private static final FailureHook NO_FAULTS = point -> { };

    private final Path dir;
    private final int segmentLimit;
    private final FileChannel leaseFile;
    private final FileLock lease;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final FailureHook faultHook;
    private boolean poisoned;
    private FileChannel writer;
    private long writerSize;
    private long nextOffset;
    private long totalPayloadBytes;

    private PartitionDiskLog(Path dir, int segmentLimit, FileChannel leaseFile, FileLock lease,
                             FailureHook faultHook) {
        this.dir = dir;
        this.segmentLimit = segmentLimit;
        this.leaseFile = leaseFile;
        this.lease = lease;
        this.faultHook = faultHook;
    }

    public static PartitionDiskLog open(Path dir) throws IOException {
        return open(dir, DEFAULT_SEGMENT_BYTES);
    }

    // Smaller segments allow deterministic rotation tests without megabytes of fsyncs.
    static PartitionDiskLog open(Path requested, int segmentLimit) throws IOException {
        return open(requested, segmentLimit, NO_FAULTS);
    }

    // Package-private test injection. Normal bridge open(dir) has NO hook.
    static PartitionDiskLog open(Path requested, int segmentLimit, FailureHook hook)
            throws IOException {
        if (hook == null) throw new IOException("missing fault hook");
        if (segmentLimit < 128 || segmentLimit > 32 * 1024 * 1024)
            throw new IOException("invalid segment rotation limit");
        Path dir = requested.toAbsolutePath().normalize();
        if (Files.isSymbolicLink(dir)) throw new IOException("symlink log directory refused");
        if (!Files.exists(dir, LinkOption.NOFOLLOW_LINKS)) {
            Path parent = dir.getParent();
            if (parent == null || !Files.isDirectory(parent, LinkOption.NOFOLLOW_LINKS)
                    || Files.isSymbolicLink(parent))
                throw new IOException("log directory parent must be regular");
            Files.createDirectory(dir);
            syncDirectory(parent);
        }
        if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS) || Files.isSymbolicLink(dir))
            throw new IOException("invalid log directory");
        Path lockPath = dir.resolve(LOCK_FILE);
        if (Files.isSymbolicLink(lockPath)) throw new IOException("symlink lease refused");
        FileChannel channel = FileChannel.open(lockPath, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
        FileLock lock = null;
        try {
            try { lock = channel.tryLock(); }
            catch (OverlappingFileLockException conflict) {
                throw new IOException("partition lease already owned", conflict);
            }
            if (lock == null) throw new IOException("partition lease already owned");
            syncDirectory(dir);
            PartitionDiskLog opened = new PartitionDiskLog(dir, segmentLimit, channel, lock, hook);
            try {
                opened.scan(null);
                opened.openTail();
                return opened;
            } catch (IOException | RuntimeException failed) {
                opened.close();
                throw failed;
            }
        } catch (IOException | RuntimeException failed) {
            if (lock == null) channel.close();
            throw failed;
        }
    }

    private static void syncDirectory(Path path) throws IOException {
        try (FileChannel directory = FileChannel.open(path, StandardOpenOption.READ)) {
            directory.force(true);
        }
    }

    private static String fileName(long start) {
        return String.format(Locale.ROOT, "%020d.seg", start);
    }

    private List<Path> segments() throws IOException {
        List<Path> found = new ArrayList<>();
        try (var paths = Files.list(dir)) {
            for (Path path : (Iterable<Path>) paths::iterator) {
                String name = path.getFileName().toString();
                if (name.equals(LOCK_FILE)) {
                    if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
                            || Files.isSymbolicLink(path))
                        throw new IOException("unsafe lease file");
                    continue;
                }
                if (!name.matches("[0-9]{20}\\.seg")
                        || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
                        || Files.isSymbolicLink(path))
                    throw new IOException("unexpected/unsafe log directory entry: " + name);
                found.add(path);
            }
        }
        found.sort(Comparator.comparing(p -> p.getFileName().toString()));
        return found;
    }

    private static void fullyRead(FileChannel ch, ByteBuffer dst, long at) throws IOException {
        while (dst.hasRemaining()) {
            int count = ch.read(dst, at);
            if (count < 0) throw new EOFException("torn log entry");
            if (count == 0) throw new IOException("zero-progress disk read");
            at += count;
        }
    }

    private static void fullyWrite(FileChannel ch, ByteBuffer bytes) throws IOException {
        while (bytes.hasRemaining()) {
            if (ch.write(bytes) <= 0) throw new IOException("zero-progress disk write");
        }
    }

    private static int crc(long offset, byte[] bytes) {
        ByteBuffer fields = ByteBuffer.allocate(12).order(ByteOrder.BIG_ENDIAN);
        fields.putLong(offset).putInt(bytes.length);
        CRC32C crc = new CRC32C();
        crc.update(fields.array(), 0, fields.capacity());
        crc.update(bytes, 0, bytes.length);
        return (int) crc.getValue();
    }

    private static void checkBatch(byte[] bytes) throws IOException {
        try {
            List<KafkaWire.Batch> parsed = KafkaWire.parseBatches(bytes);
            if (parsed.size() != 1 || parsed.get(0).recordCount() != 1
                    || parsed.get(0).lastOffsetDelta() != 0)
                throw new IOException("unsupported durable batch layout");
        } catch (KafkaWire.Malformed rejected) {
            throw new IOException("corrupt Kafka magic-2 batch", rejected);
        }
    }

    /** Scans all segments and optionally streams each recovered entry to Atto. */
    private void scan(Replay receiver) throws IOException {
        long expected = 0, payloadBytes = 0;
        List<Path> segments = segments();
        for (int index = 0; index < segments.size(); index++) {
            Path path = segments.get(index);
            long start;
            try { start = Long.parseLong(path.getFileName().toString().substring(0, 20)); }
            catch (NumberFormatException invalid) { throw new IOException("invalid segment name", invalid); }
            if (start != expected) throw new IOException("segment offset discontinuity");
            try (FileChannel input = FileChannel.open(path, StandardOpenOption.READ,
                    LinkOption.NOFOLLOW_LINKS)) {
                long size = input.size(), cursor = 0;
                if (size == 0 && (index != segments.size() - 1 || index != 0))
                    throw new IOException("empty durable segment");
                if (size > segmentLimit) throw new IOException("segment exceeds configured cap");
                while (cursor < size) {
                    if (size - cursor < HEADER_BYTES)
                        throw new EOFException("torn record header (fail closed)");
                    ByteBuffer h = ByteBuffer.allocate(HEADER_BYTES).order(ByteOrder.BIG_ENDIAN);
                    fullyRead(input, h, cursor);
                    h.flip();
                    int magic = h.getInt();
                    long offset = h.getLong();
                    int length = h.getInt();
                    int checksum = h.getInt();
                    if (magic != MAGIC || offset != expected || offset < 0)
                        throw new IOException("record magic/offset discontinuity");
                    if (length < 61 || length > MAX_BATCH || length > size - cursor - HEADER_BYTES)
                        throw new EOFException("corrupt or torn record length");
                    byte[] bytes = new byte[length];
                    fullyRead(input, ByteBuffer.wrap(bytes), cursor + HEADER_BYTES);
                    if (crc(offset, bytes) != checksum)
                        throw new IOException("record checksum mismatch");
                    checkBatch(bytes);
                    if (expected >= MAX_RECORDS || payloadBytes > MAX_LOG_BYTES - length)
                        throw new IOException("durable log quota exceeded");
                    if (receiver != null) receiver.accept(offset, bytes);
                    expected++;
                    payloadBytes += length;
                    cursor += HEADER_BYTES + length;
                }
            }
        }
        if (receiver == null) {
            nextOffset = expected;
            totalPayloadBytes = payloadBytes;
        } else if (expected != nextOffset || payloadBytes != totalPayloadBytes) {
            throw new IOException("disk changed during replay");
        }
    }

    private void openTail() throws IOException {
        List<Path> files = segments();
        if (files.isEmpty()) {
            Path first = dir.resolve(fileName(0));
            writer = FileChannel.open(first, StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.READ, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
            syncDirectory(dir);
            writerSize = 0;
        } else {
            Path last = files.get(files.size() - 1);
            writer = FileChannel.open(last, StandardOpenOption.READ, StandardOpenOption.WRITE,
                    LinkOption.NOFOLLOW_LINKS);
            writerSize = writer.size();
            writer.position(writerSize);
        }
    }

    public synchronized void replay(Replay receiver) throws IOException {
        requireOpen();
        scan(receiver);
    }

    public synchronized long nextOffsetWitness() throws IOException {
        requireOpen();
        return nextOffset;
    }

    private void requireOpen() throws IOException {
        if (closed.get()) throw new IOException("disk lease closed");
        if (poisoned) throw new IOException("failed append: disk lease poisoned until restart");
    }

    void testFault(FaultPoint point) throws IOException {
        requireOpen();
        faultHook.at(point);
    }

    /**
     * Only accepts actor-reserved offset; fsyncs segment before returning.
     * Never signals a Kafka ack and never independently reserves an offset.
     */
    public synchronized void append(long actorOffset, byte[] batch) throws IOException {
        requireOpen();
        if (actorOffset != nextOffset || actorOffset < 0 || nextOffset >= MAX_RECORDS)
            throw new IOException("stale/duplicate actor offset");
        if (batch == null || batch.length < 61 || batch.length > MAX_BATCH
                || totalPayloadBytes > MAX_LOG_BYTES - batch.length)
            throw new IOException("durable append quota exceeded");
        checkBatch(batch);
        int entrySize = HEADER_BYTES + batch.length;
        if (entrySize > segmentLimit) throw new IOException("record exceeds segment rotation limit");
        if (writerSize != 0 && writerSize + entrySize > segmentLimit) {
            writer.force(true);
            writer.close();
            Path fresh = dir.resolve(fileName(actorOffset));
            writer = FileChannel.open(fresh, StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.READ, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
            syncDirectory(dir);
            writerSize = 0;
        }
        // The following physical fault boundaries distinguish no-write,
        // torn-header, complete-but-not-fsynced, and fsynced-but-not-ACKed.
        // A failure poisons this process's lease: the only safe next step is
        // fail-closed shutdown and full scan/replay on a new actor generation.
        try {
            faultHook.at(FaultPoint.BEFORE_WRITE);
            ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES).order(ByteOrder.BIG_ENDIAN);
            header.putInt(MAGIC).putLong(actorOffset).putInt(batch.length)
                    .putInt(crc(actorOffset, batch)).flip();
            fullyWrite(writer, header);
            faultHook.at(FaultPoint.AFTER_HEADER_WRITE);
            fullyWrite(writer, ByteBuffer.wrap(batch));
            faultHook.at(FaultPoint.AFTER_PAYLOAD_WRITE);
            writer.force(true); // strict fsync-every-append, BEFORE actor COMMIT
            faultHook.at(FaultPoint.AFTER_FSYNC);
            writerSize += entrySize;
            totalPayloadBytes += batch.length;
            nextOffset++;
        } catch (IOException | RuntimeException failed) {
            poisoned = true;
            throw failed;
        }
    }

    @Override public synchronized void close() throws IOException {
        if (!closed.compareAndSet(false, true)) return;
        IOException failed = null;
        try { if (writer != null) writer.close(); } catch (IOException e) { failed = e; }
        try { lease.release(); } catch (IOException e) { if (failed == null) failed = e; }
        try { leaseFile.close(); } catch (IOException e) { if (failed == null) failed = e; }
        if (failed != null) throw failed;
    }
}
