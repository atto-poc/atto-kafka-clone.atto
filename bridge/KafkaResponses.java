import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Typed Kafka response bodies for the first single-node API versions.
 * NO storage, offset allocation or producer acknowledgment decisions occur here.
 * Callers must supply results from a verified Atto-owned partition actor.
 */
public final class KafkaResponses {
    private KafkaResponses() { }

    private static void str(ByteArrayOutputStream out, String value) throws KafkaWire.Malformed {
        if (value == null) throw new KafkaWire.Malformed("null required Kafka string");
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > KafkaWire.MAX_STRING) throw new KafkaWire.Malformed("response string too long");
        KafkaWire.putI16(out, bytes.length);
        out.writeBytes(bytes);
    }

    public static byte[] metadataV0(String topic, int partition, String host,
                                    int port, int nodeId) throws KafkaWire.Malformed {
        if (topic == null || topic.isEmpty() || topic.length() > 249 || partition < 0
                || port < 1 || port > 65535 || nodeId < 0)
            throw new KafkaWire.Malformed("invalid metadata declaration");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        KafkaWire.putI32(out, 1); // one broker
        KafkaWire.putI32(out, nodeId);
        str(out, host);
        KafkaWire.putI32(out, port);
        KafkaWire.putI32(out, 1); // one topic
        KafkaWire.putI16(out, 0); // topic error
        str(out, topic);
        KafkaWire.putI32(out, 1); // one partition
        KafkaWire.putI16(out, 0); // partition error
        KafkaWire.putI32(out, partition);
        KafkaWire.putI32(out, nodeId); // leader
        KafkaWire.putI32(out, 1); // replica count
        KafkaWire.putI32(out, nodeId);
        KafkaWire.putI32(out, 1); // ISR count
        KafkaWire.putI32(out, nodeId);
        return out.toByteArray();
    }

    /** Metadata v1 adds nullable broker rack, controller ID and is_internal flag. */
    public static byte[] metadataV1(String topic, int partition, String host,
                                    int port, int nodeId) throws KafkaWire.Malformed {
        if (topic == null || topic.isEmpty() || topic.length() > 249 || partition < 0
                || port < 1 || port > 65535 || nodeId < 0)
            throw new KafkaWire.Malformed("invalid metadata declaration");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        KafkaWire.putI32(out, 1); // broker count
        KafkaWire.putI32(out, nodeId);
        str(out, host);
        KafkaWire.putI32(out, port);
        KafkaWire.putI16(out, -1); // nullable rack
        KafkaWire.putI32(out, nodeId); // controller ID
        KafkaWire.putI32(out, 1); // topic count
        KafkaWire.putI16(out, 0); // topic error
        str(out, topic);
        out.write(0); // is_internal = false
        KafkaWire.putI32(out, 1); // partition count
        KafkaWire.putI16(out, 0); // partition error
        KafkaWire.putI32(out, partition);
        KafkaWire.putI32(out, nodeId); // leader
        KafkaWire.putI32(out, 1); // replicas
        KafkaWire.putI32(out, nodeId);
        KafkaWire.putI32(out, 1); // ISR
        KafkaWire.putI32(out, nodeId);
        return out.toByteArray();
    }

    public static byte[] produceV3(String topic, int partition, short error,
                                   long assignedBaseOffset, long logAppendTimeMs)
            throws KafkaWire.Malformed {
        if (topic == null || topic.isEmpty() || partition < 0 || error < 0
                || (error == 0 && assignedBaseOffset < 0)
                || (error != 0 && assignedBaseOffset != -1)) {
            throw new KafkaWire.Malformed("invalid produce acknowledgement data");
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        KafkaWire.putI32(out, 1); // topics
        str(out, topic);
        KafkaWire.putI32(out, 1); // partitions
        KafkaWire.putI32(out, partition);
        KafkaWire.putI16(out, error);
        KafkaWire.putI64(out, assignedBaseOffset);
        KafkaWire.putI64(out, logAppendTimeMs);
        KafkaWire.putI32(out, 0); // throttle_time_ms
        return out.toByteArray();
    }

    public record AbortedTxn(long producerId, long firstOffset) { }

    public static byte[] fetchV4(String topic, int partition, short error,
                                 long highWatermark, long lastStableOffset,
                                 List<AbortedTxn> aborted, byte[] batches)
            throws KafkaWire.Malformed {
        if (topic == null || topic.isEmpty() || partition < 0 || error < 0
                || highWatermark < 0 || lastStableOffset < 0
                || lastStableOffset > highWatermark || aborted == null || aborted.size() > 128
                || (error != 0 && batches != null)) {
            throw new KafkaWire.Malformed("invalid fetch response state");
        }
        if (batches != null) {
            if (batches.length == 0 || batches.length > KafkaWire.MAX_FRAME)
                throw new KafkaWire.Malformed("empty/oversize fetch records");
            KafkaWire.parseBatches(batches);
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        KafkaWire.putI32(out, 0); // throttle
        KafkaWire.putI32(out, 1); // one topic
        str(out, topic);
        KafkaWire.putI32(out, 1); // one partition
        KafkaWire.putI32(out, partition);
        KafkaWire.putI16(out, error);
        KafkaWire.putI64(out, highWatermark);
        KafkaWire.putI64(out, lastStableOffset);
        KafkaWire.putI32(out, aborted.size());
        for (AbortedTxn tx : aborted) {
            if (tx.producerId() < 0 || tx.firstOffset() < 0)
                throw new KafkaWire.Malformed("invalid aborted transaction");
            KafkaWire.putI64(out, tx.producerId());
            KafkaWire.putI64(out, tx.firstOffset());
        }
        if (batches == null) KafkaWire.putI32(out, -1);
        else {
            KafkaWire.putI32(out, batches.length);
            out.writeBytes(batches);
        }
        return out.toByteArray();
    }

    public static byte[] listOffsetsV1(String topic, int partition, short error,
                                       long timestamp, long offset) throws KafkaWire.Malformed {
        if (topic == null || topic.isEmpty() || partition < 0 || error < 0
                || (error == 0 && offset < 0))
            throw new KafkaWire.Malformed("invalid ListOffsets state");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        KafkaWire.putI32(out, 1);
        str(out, topic);
        KafkaWire.putI32(out, 1);
        KafkaWire.putI32(out, partition);
        KafkaWire.putI16(out, error);
        KafkaWire.putI64(out, timestamp);
        KafkaWire.putI64(out, offset);
        return out.toByteArray();
    }
}
