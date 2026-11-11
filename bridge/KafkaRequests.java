import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Strict parsing of a deliberately tiny, version-pinned Kafka request subset.
 * These are host-only protocol contracts, not a host-implemented message log.
 */
public final class KafkaRequests {
    private KafkaRequests() { }

    public record Produce(String transactionalId, short acks, int timeoutMs, List<ProducedPartition> partitions) { }
    public record ProducedPartition(String topic, int partition, byte[] recordBatches) { }
    public record Fetch(int replicaId, int maxWaitMs, int minBytes, int maxBytes,
                        int isolationLevel, List<FetchedPartition> partitions) { }
    public record FetchedPartition(String topic, int partition, long offset, int maxBytes) { }
    public record ListOffsets(List<OffsetQuery> partitions) { }
    public record OffsetQuery(String topic, int partition, long timestamp) { }
    public record Metadata(List<String> topics, boolean allTopics) { }

    public static void apiVersions(KafkaWire.Request request) throws KafkaWire.Malformed {
        int v = request.apiVersion();
        if (request.apiKey() != 18 || v < 0 || v > 4)
            throw new KafkaWire.Malformed("unsupported ApiVersions version");
        KafkaWire.Cursor c = new KafkaWire.Cursor(request.body());
        if (v >= 3) {
            c.compactString(false, 256); // client software name
            c.compactString(false, 256); // version
            c.tags();
        }
        c.atEnd();
    }

    public static Metadata metadataV0(byte[] body) throws KafkaWire.Malformed {
        KafkaWire.Cursor c = new KafkaWire.Cursor(body);
        int count = c.i32();
        if (count == -1) { c.atEnd(); return new Metadata(List.of(), true); }
        if (count < 0 || count > KafkaWire.MAX_TOPICS)
            throw new KafkaWire.Malformed("topic count");
        List<String> topics = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < count; i++) {
            String topic = c.legacyString(false, 249);
            if (topic.isEmpty() || !seen.add(topic)) throw new KafkaWire.Malformed("invalid/duplicate topic");
            topics.add(topic);
        }
        c.atEnd();
        return new Metadata(List.copyOf(topics), false);
    }

    public static Produce produceV3(byte[] body) throws KafkaWire.Malformed {
        KafkaWire.Cursor c = new KafkaWire.Cursor(body);
        String transaction = c.legacyString(true, 256);
        if (transaction != null && transaction.isEmpty())
            throw new KafkaWire.Malformed("invalid transaction ID");
        short acks = c.i16();
        if (acks != -1 && acks != 0 && acks != 1)
            throw new KafkaWire.Malformed("invalid acks");
        int timeout = c.i32();
        if (timeout < 0 || timeout > 300_000) throw new KafkaWire.Malformed("invalid timeout");
        int nTopics = c.arrayCount(KafkaWire.MAX_TOPICS);
        List<ProducedPartition> parts = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < nTopics; i++) {
            String topic = c.legacyString(false, 249);
            if (topic.isEmpty()) throw new KafkaWire.Malformed("empty topic");
            int nParts = c.arrayCount(KafkaWire.MAX_PARTITIONS);
            for (int j = 0; j < nParts; j++) {
                int partition = c.i32();
                if (partition < 0 || !seen.add(topic.length() + ":" + topic + ":" + partition))
                    throw new KafkaWire.Malformed("bad or duplicate partition");
                byte[] records = c.nullableBytes(KafkaWire.MAX_FRAME);
                if (records == null || records.length == 0)
                    throw new KafkaWire.Malformed("no record batches");
                for (KafkaWire.Batch batch : KafkaWire.parseBatches(records)) {
                    if ((batch.attributes() & 0x7) != 0)
                        throw new KafkaWire.Malformed("compressed records not yet supported");
                }
                parts.add(new ProducedPartition(topic, partition, records));
                if (parts.size() > KafkaWire.MAX_PARTITIONS)
                    throw new KafkaWire.Malformed("total partition count exceeds cap");
            }
        }
        c.atEnd();
        return new Produce(transaction, acks, timeout, List.copyOf(parts));
    }

    public static Fetch fetchV4(byte[] body) throws KafkaWire.Malformed {
        KafkaWire.Cursor c = new KafkaWire.Cursor(body);
        int replicaId = c.i32();
        int maxWait = c.i32();
        int minBytes = c.i32();
        int maxBytes = c.i32();
        int isolation = c.u8();
        if (replicaId < -1 || maxWait < 0 || maxWait > 300_000
                || minBytes < 0 || minBytes > KafkaWire.MAX_FRAME
                || maxBytes < 1 || maxBytes > KafkaWire.MAX_FRAME || isolation > 1)
            throw new KafkaWire.Malformed("fetch limits");
        int nTopics = c.arrayCount(KafkaWire.MAX_TOPICS);
        List<FetchedPartition> parts = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < nTopics; i++) {
            String topic = c.legacyString(false, 249);
            if (topic.isEmpty()) throw new KafkaWire.Malformed("empty topic");
            int nParts = c.arrayCount(KafkaWire.MAX_PARTITIONS);
            for (int j = 0; j < nParts; j++) {
                int partition = c.i32();
                long offset = c.i64();
                int maxPartitionBytes = c.i32();
                if (partition < 0 || offset < 0 || maxPartitionBytes < 1
                        || maxPartitionBytes > KafkaWire.MAX_FRAME
                        || !seen.add(topic.length() + ":" + topic + ":" + partition))
                    throw new KafkaWire.Malformed("invalid fetch partition");
                parts.add(new FetchedPartition(topic, partition, offset, maxPartitionBytes));
                if (parts.size() > KafkaWire.MAX_PARTITIONS) throw new KafkaWire.Malformed("too many partitions");
            }
        }
        c.atEnd();
        return new Fetch(replicaId, maxWait, minBytes, maxBytes, isolation, List.copyOf(parts));
    }

    public static ListOffsets listOffsetsV1(byte[] body) throws KafkaWire.Malformed {
        KafkaWire.Cursor c = new KafkaWire.Cursor(body);
        int replicaId = c.i32();
        if (replicaId < -1) throw new KafkaWire.Malformed("invalid replica");
        int nTopics = c.arrayCount(KafkaWire.MAX_TOPICS);
        List<OffsetQuery> parts = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < nTopics; i++) {
            String topic = c.legacyString(false, 249);
            if (topic.isEmpty()) throw new KafkaWire.Malformed("empty topic");
            int nParts = c.arrayCount(KafkaWire.MAX_PARTITIONS);
            for (int j = 0; j < nParts; j++) {
                int p = c.i32();
                long ts = c.i64();
                if (p < 0 || !seen.add(topic.length() + ":" + topic + ":" + p))
                    throw new KafkaWire.Malformed("invalid offset query");
                parts.add(new OffsetQuery(topic, p, ts));
                if (parts.size() > KafkaWire.MAX_PARTITIONS) throw new KafkaWire.Malformed("too many partitions");
            }
        }
        c.atEnd();
        return new ListOffsets(List.copyOf(parts));
    }
}
