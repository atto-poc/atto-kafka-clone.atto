import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;
import java.util.zip.CRC32C;

/** Deterministic Java-only reference tests. No Atto guest executes here. */
public final class KafkaPartitionReferenceTest {
    private static int checks;
    private static void ok(boolean value, String why) {
        if (!value) throw new AssertionError(why);
        checks++;
    }
    @FunctionalInterface private interface Checked { void run() throws Exception; }
    private static void bad(Checked checked, String why) throws Exception {
        try { checked.run(); }
        catch (KafkaWire.Malformed expected) { checks++; return; }
        throw new AssertionError("expected rejection: " + why);
    }
    static byte[] batch() {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        KafkaWire.putI64(out, 0);
        KafkaWire.putI32(out, 0);
        KafkaWire.putI32(out, 0);
        out.write(2);
        KafkaWire.putI32(out, 0);
        KafkaWire.putI16(out, 0);
        KafkaWire.putI32(out, 0);
        KafkaWire.putI64(out, 1000);
        KafkaWire.putI64(out, 1000);
        KafkaWire.putI64(out, -1);
        KafkaWire.putI16(out, -1);
        KafkaWire.putI32(out, -1);
        KafkaWire.putI32(out, 1);
        out.writeBytes(new byte[] {14, 0, 0, 0, 1, 2, 65, 0});
        byte[] bytes = out.toByteArray();
        ByteBuffer view = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        view.putInt(8, bytes.length - 12);
        CRC32C crc = new CRC32C();
        crc.update(bytes, 21, bytes.length - 21);
        view.putInt(17, (int) crc.getValue());
        return bytes;
    }
    public static void main(String[] args) throws Exception {
        KafkaPartitionReference ref = new KafkaPartitionReference();
        byte[] original = batch();
        ok(ref.append(original) == 0L, "first offset");
        ok(ref.append(original) == 1L, "second offset");
        ok(ByteBuffer.wrap(original).getLong(0) == 0L, "caller buffer unchanged");
        List<byte[]> fetched = ref.fetch(0, 1_024);
        ok(fetched.size() == 2, "ordered fetch");
        ok(ByteBuffer.wrap(fetched.get(1)).getLong(0) == 1L, "base offset rewrite");
        ok(KafkaWire.parseBatches(fetched.get(1)).size() == 1, "CRC remains valid");
        fetched.get(0)[0] ^= 0x11;
        ok(ByteBuffer.wrap(ref.fetch(0, 1_024).get(0)).getLong(0) == 0L,
                "returned buffer cannot corrupt owner");
        ok(ref.fetch(1, original.length).size() == 1, "single bounded fetch");
        ok(ref.fetch(0, original.length - 1).isEmpty(), "no partial batch");
        ok(ref.fetch(2, 1_024).isEmpty(), "high watermark exclusive");
        ok(ref.highWatermark() == 2L && ref.recordCount() == 2,
                "offset and count consistent");
        bad(() -> ref.fetch(-1, 100), "negative offset");
        bad(() -> ref.fetch(0, KafkaPartitionReference.MAX_LOG_BYTES + 1),
                "unbounded fetch");
        byte[] corrupt = original.clone();
        corrupt[corrupt.length - 1] ^= 1;
        bad(() -> ref.append(corrupt), "bad CRC");
        bad(() -> ref.append(new byte[KafkaPartitionReference.MAX_BATCH_BYTES + 1]),
                "oversized batch");
        // Valid CRC does not authorize unsupported semantic batch types.
        for (int flags : new int[] {1, 0x10, 0x20}) {
            byte[] unsupported = original.clone();
            ByteBuffer mutable = ByteBuffer.wrap(unsupported).order(ByteOrder.BIG_ENDIAN);
            mutable.putShort(21, (short) flags);
            CRC32C recomputed = new CRC32C();
            recomputed.update(unsupported, 21, unsupported.length - 21);
            mutable.putInt(17, (int) recomputed.getValue());
            bad(() -> ref.append(unsupported), "unsupported attributes " + flags);
        }
        ok(ref.recordCount() == 2 && ref.retainedBytes() == 2 * original.length,
                "failed semantic admission does not consume record or byte capacity");
        ok(ref.highWatermark() == 2L, "failed append does not advance offset");
        System.out.println("KAFKA_JAVA_PARTITION_REFERENCE=PASS checks=" + checks
                + " atto_guest=NOT_EXECUTED");
    }
}
