import java.io.ByteArrayOutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

/** Real TCP roundtrip of the standalone Java-only partition reference. */
public final class KafkaJavaReferenceServerTest {
    private static int checks;
    private static void ok(boolean condition, String reason) {
        if (!condition) throw new AssertionError(reason);
        checks++;
    }
    private static void string(ByteArrayOutputStream out, String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        KafkaWire.putI16(out, bytes.length);
        out.writeBytes(bytes);
    }
    private static byte[] request(int key, int version, int id, byte[] body) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        KafkaWire.putI16(out, key);
        KafkaWire.putI16(out, version);
        KafkaWire.putI32(out, id);
        string(out, "reference-client");
        out.writeBytes(body);
        return KafkaWire.requestFrame(out.toByteArray());
    }
    private static ByteBuffer call(Socket socket, int key, int version, int id, byte[] body)
            throws Exception {
        socket.getOutputStream().write(request(key, version, id, body));
        byte[] payload = KafkaWire.readFrame(socket.getInputStream());
        ok(payload != null && payload.length >= 10, "must receive real Kafka reply frame");
        ByteBuffer parsed = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
        ok(parsed.getInt() == id, "correlation preserved through real TCP");
        return parsed;
    }
    private static byte[] produce(byte[] batch) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        KafkaWire.putI16(out, -1);
        KafkaWire.putI16(out, 1);
        KafkaWire.putI32(out, 1_000);
        KafkaWire.putI32(out, 1);
        string(out, "events");
        KafkaWire.putI32(out, 1);
        KafkaWire.putI32(out, 0);
        KafkaWire.putI32(out, batch.length);
        out.writeBytes(batch);
        return out.toByteArray();
    }
    private static byte[] fetch(long offset) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        KafkaWire.putI32(out, -1);
        KafkaWire.putI32(out, 100);
        KafkaWire.putI32(out, 1);
        KafkaWire.putI32(out, 65_536);
        out.write(0);
        KafkaWire.putI32(out, 1);
        string(out, "events");
        KafkaWire.putI32(out, 1);
        KafkaWire.putI32(out, 0);
        KafkaWire.putI64(out, offset);
        KafkaWire.putI32(out, 65_536);
        return out.toByteArray();
    }
    private static byte[] offsets(long timestamp) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        KafkaWire.putI32(out, -1);
        KafkaWire.putI32(out, 1);
        string(out, "events");
        KafkaWire.putI32(out, 1);
        KafkaWire.putI32(out, 0);
        KafkaWire.putI64(out, timestamp);
        return out.toByteArray();
    }
    private static byte[] body(ByteBuffer data) {
        byte[] out = new byte[data.remaining()];
        data.get(out);
        return out;
    }
    public static void main(String[] args) throws Exception {
        try (KafkaJavaReferenceServer server = KafkaJavaReferenceServer.start(0);
             Socket producer = new Socket("127.0.0.1", server.localPort());
             Socket consumer = new Socket("127.0.0.1", server.localPort())) {
            producer.setSoTimeout(3000);
            consumer.setSoTimeout(3000);
            ok(call(consumer, 18, 0, 101, new byte[0]).getShort() == 0,
                    "ApiVersions success");
            ByteArrayOutputStream meta = new ByteArrayOutputStream();
            KafkaWire.putI32(meta, -1);
            ByteBuffer md = call(consumer, 3, 0, 102, meta.toByteArray());
            ok(md.getInt() == 1, "one advertised broker");
            byte[] original = KafkaPartitionReferenceTest.batch();
            ByteBuffer produced = call(producer, 0, 3, 103, produce(original));
            KafkaWire.Cursor pc = new KafkaWire.Cursor(body(produced));
            ok(pc.arrayCount(1) == 1 && "events".equals(pc.legacyString(false, 249))
                    && pc.arrayCount(1) == 1 && pc.i32() == 0, "produce topic and partition");
            ok(pc.i16() == 0 && pc.i64() == 0, "record offset committed exactly once");
            ok(pc.i64() == -1 && pc.i32() == 0, "append time and throttle");
            pc.atEnd();
            ByteBuffer fetched = call(consumer, 1, 4, 104, fetch(0));
            KafkaWire.Cursor fc = new KafkaWire.Cursor(body(fetched));
            ok(fc.i32() == 0 && fc.arrayCount(1) == 1
                    && "events".equals(fc.legacyString(false, 249))
                    && fc.arrayCount(1) == 1 && fc.i32() == 0, "fetch topic header");
            ok(fc.i16() == 0 && fc.i64() == 1 && fc.i64() == 1, "watermarks");
            ok(fc.arrayCount(128) == 0, "no transactions");
            byte[] batch = fc.nullableBytes(65_536);
            ok(batch != null && KafkaWire.parseBatches(batch).size() == 1,
                    "fetched batch passes CRC and record validation");
            ok(Arrays.equals(batch, original), "base zero batch unchanged");
            fc.atEnd();
            ByteBuffer latest = call(consumer, 2, 1, 105, offsets(-1));
            KafkaWire.Cursor lc = new KafkaWire.Cursor(body(latest));
            ok(lc.arrayCount(1) == 1 && "events".equals(lc.legacyString(false, 249))
                    && lc.arrayCount(1) == 1 && lc.i32() == 0 && lc.i16() == 0,
                    "ListOffsets topic and partition");
            ok(lc.i64() == -1 && lc.i64() == 1, "ListOffsets latest");
            lc.atEnd();
            ByteBuffer earliest = call(consumer, 2, 1, 106, offsets(-2));
            KafkaWire.Cursor ec = new KafkaWire.Cursor(body(earliest));
            ok(ec.arrayCount(1) == 1 && "events".equals(ec.legacyString(false, 249))
                    && ec.arrayCount(1) == 1 && ec.i32() == 0 && ec.i16() == 0,
                    "ListOffsets earliest topic and partition");
            ok(ec.i64() == -1 && ec.i64() == 0, "ListOffsets earliest");
            ec.atEnd();

            // An invalid control packet must close only its own connection.
            try (Socket malformed = new Socket("127.0.0.1", server.localPort())) {
                malformed.setSoTimeout(3000);
                malformed.getOutputStream().write(new byte[4]);
                malformed.getOutputStream().flush();
                ok(malformed.getInputStream().read() == -1, "invalid length closes connection");
            }
            ByteBuffer later = call(consumer, 1, 4, 107, fetch(1));
            ok(later != null, "malformed client does not poison healthy clients");
            ok(server.localPort() > 0, "loopback ephemeral port");
        }
        System.out.println("KAFKA_JAVA_TCP_REFERENCE=PASS checks=" + checks
                + " DURABILITY=NONE ATTO_GUEST=NOT_EXECUTED");
    }
}
