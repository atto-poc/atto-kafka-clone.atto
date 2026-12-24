import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

/** HOST_ONLY framing tests; never native Atto actor or Kafka network evidence. */
public final class KafkaBinaryRangeFrameTest {
    private static int checks;
    private KafkaBinaryRangeFrameTest() { }

    private static void ok(boolean valid, String message) {
        if (!valid) throw new AssertionError(message);
        checks++;
    }

    private static byte[] frame(byte[] payload) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN)
                .putInt(payload.length).array());
        out.writeBytes(payload);
        return out.toByteArray();
    }

    private static void reject(byte[] data, int budget, String message) throws Exception {
        try {
            KafkaAttoTcpBridge.Disk.readBoundedBatch(
                    new ByteArrayInputStream(data), new byte[4], budget);
            throw new AssertionError("accepted invalid " + message);
        } catch (IOException required) {
            checks++;
        }
    }

    public static void main(String[] args) throws Exception {
        byte[] small = new byte[61];
        for (int i = 0; i < small.length; i++) small[i] = (byte) i;
        small[0] = 10; small[1] = 0; small[2] = (byte) 255;
        byte[] largest = new byte[65536];
        largest[0] = (byte) 128; largest[65535] = (byte) 255;

        ByteArrayInputStream pair = new ByteArrayInputStream(
                concat(frame(small), frame(largest)));
        byte[] scratch = new byte[4];
        ok(Arrays.equals(KafkaAttoTcpBridge.Disk.readBoundedBatch(
                pair, scratch, 65536), small), "first framed payload bytes incl LF/NUL");
        ok(Arrays.equals(KafkaAttoTcpBridge.Disk.readBoundedBatch(
                pair, scratch, 65536), largest), "maximum 64KiB framed payload");
        ok(pair.available() == 0, "no overread into following frame");

        reject(new byte[0], 65536, "missing length");
        reject(new byte[] {0, 0, 0}, 65536, "truncated length");
        reject(new byte[] {0, 0, 0, 0}, 65536, "zero length");
        reject(new byte[] {0, 0, 0, 60}, 65536, "under minimum");
        reject(new byte[] {0, 1, 0, 1}, 65536, "over maximum");
        reject(new byte[] {(byte) 255, (byte) 255, (byte) 255, (byte) 255},
                65536, "negative two's-complement length");
        reject(new byte[] {61, 0, 0, 0}, 65536, "little-endian length");
        reject(frame(small), 60, "budget smaller than batch");
        reject(frame(small), -1, "negative budget");
        reject(Arrays.copyOf(frame(small), 8), 65536, "truncated batch");
        reject(Arrays.copyOf(frame(largest), 65539), 65536, "one-byte short max");

        try {
            KafkaAttoTcpBridge.Disk.readBoundedBatch(
                    new ByteArrayInputStream(frame(small)), new byte[3], 65536);
            throw new AssertionError("accepted malformed scratch size");
        } catch (IOException required) { checks++; }

        System.out.println("HOST_ONLY_KAFKA_BINARY_FRAME_PASS checks=" + checks
                + " ATTO_GUEST=NOT_EXECUTED LLVM_GUEST=NOT_EXECUTED");
    }

    private static byte[] concat(byte[] left, byte[] right) {
        byte[] result = Arrays.copyOf(left, left.length + right.length);
        System.arraycopy(right, 0, result, left.length, right.length);
        return result;
    }
}
