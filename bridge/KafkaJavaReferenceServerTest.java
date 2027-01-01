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
        return produce(batch, null, 1);
    }
    private static byte[] produce(byte[] batch, String tx, int acks) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        if (tx == null) KafkaWire.putI16(out, -1); else string(out, tx);
        KafkaWire.putI16(out, acks);
        KafkaWire.putI32(out, 1_000);
        KafkaWire.putI32(out, 1);
        string(out, "events");
        KafkaWire.putI32(out, 1);
        KafkaWire.putI32(out, 0);
        KafkaWire.putI32(out, batch.length);
        out.writeBytes(batch);
        return out.toByteArray();
    }
    private static void rejected(int port, int key, int version, byte[] body) throws Exception {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(3000);
            socket.getOutputStream().write(request(key, version, 900, body));
            socket.getOutputStream().flush();
            try {
                ok(socket.getInputStream().read() == -1, "unsupported mode closes without response");
            } catch (java.net.SocketTimeoutException timeout) {
                throw new AssertionError("timeout is not rejection", timeout);
            } catch (java.net.SocketException reset) {
                checks++;
            }
        }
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

            // Repeat the same exact-valid input over TCP: only the stored clone
            // receives a new base offset; the CRC covers bytes starting at 21.
            ByteBuffer second = call(producer, 0, 3, 108, produce(original));
            KafkaWire.Cursor p2 = new KafkaWire.Cursor(body(second));
            ok(p2.arrayCount(1) == 1 && "events".equals(p2.legacyString(false, 249))
                    && p2.arrayCount(1) == 1 && p2.i32() == 0, "second produce partition");
            ok(p2.i16() == 0 && p2.i64() == 1, "monotonic offset across TCP clients");
            ok(p2.i64() == -1 && p2.i32() == 0, "second append time and throttle");
            p2.atEnd();
            ByteBuffer fetchSecond = call(consumer, 1, 4, 109, fetch(1));
            KafkaWire.Cursor f2 = new KafkaWire.Cursor(body(fetchSecond));
            ok(f2.i32() == 0 && f2.arrayCount(1) == 1
                    && "events".equals(f2.legacyString(false, 249))
                    && f2.arrayCount(1) == 1 && f2.i32() == 0, "second fetch partition");
            ok(f2.i16() == 0 && f2.i64() == 2 && f2.i64() == 2
                    && f2.arrayCount(128) == 0, "atomic snapshot watermarks");
            byte[] secondBatch = f2.nullableBytes(65_536);
            ok(secondBatch != null && ByteBuffer.wrap(secondBatch).getLong(0) == 1L
                    && KafkaWire.parseBatches(secondBatch).size() == 1,
                    "nonzero offset stored as CRC-valid record");
            ok(ByteBuffer.wrap(original).getLong(0) == 0L, "source batch remains immutable");
            f2.atEnd();
            ByteBuffer noRecords = call(consumer, 1, 4, 110, fetch(2));
            KafkaWire.Cursor f3 = new KafkaWire.Cursor(body(noRecords));
            ok(f3.i32() == 0 && f3.arrayCount(1) == 1
                    && "events".equals(f3.legacyString(false, 249))
                    && f3.arrayCount(1) == 1 && f3.i32() == 0, "empty fetch partition");
            ok(f3.i16() == 0 && f3.i64() == 2 && f3.i64() == 2
                    && f3.arrayCount(128) == 0 && f3.nullableBytes(65_536) == null,
                    "offset equals exclusive high watermark");
            f3.atEnd();
            rejected(server.localPort(), 1, 4, fetch(3));
            rejected(server.localPort(), 1, 4, fetch(Long.MAX_VALUE));
            ok(call(consumer, 1, 4, 112, fetch(2)) != null, "exclusive watermark remains a valid empty fetch");

            byte[] replicaQuery = offsets(-1);
            java.nio.ByteBuffer.wrap(replicaQuery).putInt(0, 0);
            rejected(server.localPort(), 2, 1, replicaQuery);
            // Unsupported semantic modes must be rejected before log mutation.
            rejected(server.localPort(), 0, 3, produce(original, "tx", 1));
            rejected(server.localPort(), 0, 3, produce(original, null, -1));
            byte[] committed = fetch(0);
            committed[16] = 1;
            rejected(server.localPort(), 1, 4, committed);
            KafkaWire.Cursor unchanged = new KafkaWire.Cursor(body(call(consumer, 2, 1, 111, offsets(-1))));
            ok(unchanged.arrayCount(1) == 1 && "events".equals(unchanged.legacyString(false, 249))
                    && unchanged.arrayCount(1) == 1 && unchanged.i32() == 0 && unchanged.i16() == 0,
                    "healthy offset query after rejected modes");
            ok(unchanged.i64() == -1 && unchanged.i64() == 2, "no unsupported request changed the log");
            unchanged.atEnd();

            // Unsupported semantic modes must be rejected before log mutation.
            rejected(server.localPort(), 0, 3, produce(original, "tx", 1));
            rejected(server.localPort(), 0, 3, produce(original, null, -1));
            byte[] committed = fetch(0);
            committed[16] = 1;
            rejected(server.localPort(), 1, 4, committed);
            KafkaWire.Cursor unchanged = new KafkaWire.Cursor(body(call(consumer, 2, 1, 111, offsets(-1))));
            ok(unchanged.arrayCount(1) == 1 && "events".equals(unchanged.legacyString(false, 249))
                    && unchanged.arrayCount(1) == 1 && unchanged.i32() == 0 && unchanged.i16() == 0,
                    "healthy offset query after rejected modes");
            ok(unchanged.i64() == -1 && unchanged.i64() == 2, "no unsupported request changed the log");
            unchanged.atEnd();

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
        // Explicit shutdown must retire connected workers, even when a client
        // has sent only the beginning of its next frame.
        try (KafkaJavaReferenceServer server = KafkaJavaReferenceServer.start(0);
             Socket idle = new Socket("127.0.0.1", server.localPort());
             Socket partial = new Socket("127.0.0.1", server.localPort())) {
            idle.setSoTimeout(3000);
            partial.setSoTimeout(3000);
            ok(call(idle, 18, 0, 201, new byte[0]).getShort() == 0, "idle client admitted");
            ok(call(partial, 18, 0, 202, new byte[0]).getShort() == 0, "partial client admitted");
            partial.getOutputStream().write(new byte[]{0, 0, 0, 20, 0});
            partial.getOutputStream().flush();
            server.close();
            for (Socket peer : List.of(idle, partial)) {
                try { ok(peer.getInputStream().read() == -1, "shutdown retires live peer"); }
                catch (java.net.SocketTimeoutException timeout) {
                    throw new AssertionError("shutdown leaked a connected socket", timeout);
                } catch (java.net.SocketException reset) { checks++; }
            }
            server.close(); // repeat close is safe
        }
        System.out.println("KAFKA_JAVA_TCP_REFERENCE=PASS checks=" + checks
                + " DURABILITY=NONE ATTO_GUEST=NOT_EXECUTED");
    }
}
