import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

/**
 * Independent, in-memory Java partition oracle for the deliberately small
 * single-record Kafka v2 batch subset accepted by the Atto TCP experiment.
 *
 * This is NOT an Atto backend, Kafka server, durable log or upstream Kafka.
 * Run the same batches against the Atto actor before claiming parity.
 */
public final class KafkaPartitionReference {
    public static final int MAX_RECORDS = 4096;
    public static final int MAX_LOG_BYTES = 8 * 1024 * 1024;
    public static final int MAX_BATCH_BYTES = 64 * 1024;

    private final ArrayList<byte[]> log = new ArrayList<>();
    private int usedBytes;
    private long nextOffset;

    public synchronized long append(byte[] input) throws KafkaWire.Malformed {
        if (input == null || input.length > MAX_BATCH_BYTES) {
            throw new KafkaWire.Malformed("batch too large or null");
        }
        List<KafkaWire.Batch> parsed = KafkaWire.parseBatches(input);
        if (parsed.size() != 1 || parsed.get(0).recordCount() != 1
                || parsed.get(0).lastOffsetDelta() != 0
                || parsed.get(0).producerId() != -1
                || (parsed.get(0).attributes() & 0x37) != 0) {
            // Compression (bits 0..2), transactional and control markers
            // (bits 4..5) require semantics not implemented by this oracle.
            throw new KafkaWire.Malformed("only single non-idempotent records supported");
        }
        if (log.size() >= MAX_RECORDS || input.length > MAX_LOG_BYTES - usedBytes
                || nextOffset == Long.MAX_VALUE) {
            throw new KafkaWire.Malformed("partition capacity exhausted");
        }
        byte[] owned = input.clone();
        ByteBuffer.wrap(owned).order(ByteOrder.BIG_ENDIAN).putLong(0, nextOffset);
        long assigned = nextOffset++;
        usedBytes += owned.length;
        log.add(owned);
        return assigned;
    }

    public record Snapshot(long highWatermark, List<byte[]> batches) { }

    /**
     * One atomic partition view: bytes and watermark come from the same state.
     * All returned arrays are detached copies; no mutable owner state escapes.
     */
    public synchronized Snapshot snapshot(long fromOffset, int maxBytes) throws KafkaWire.Malformed {
        if (fromOffset < 0 || maxBytes < 0 || maxBytes > MAX_LOG_BYTES) {
            throw new KafkaWire.Malformed("invalid fetch bound or offset");
        }
        ArrayList<byte[]> result = new ArrayList<>();
        int used = 0;
        if (fromOffset < nextOffset && maxBytes != 0) {
            for (int i = (int) fromOffset; i < log.size(); i++) {
                byte[] batch = log.get(i);
                if (batch.length > maxBytes - used) break;
                result.add(batch.clone());
                used += batch.length;
            }
        }
        return new Snapshot(nextOffset, List.copyOf(result));
    }

    /** Backward-compatible bounded read convenience for model-only tests. */
    public List<byte[]> fetch(long fromOffset, int maxBytes) throws KafkaWire.Malformed {
        return snapshot(fromOffset, maxBytes).batches();
    }

    public synchronized long highWatermark() { return nextOffset; }
    public synchronized int recordCount() { return log.size(); }
    public synchronized int retainedBytes() { return usedBytes; }
}
