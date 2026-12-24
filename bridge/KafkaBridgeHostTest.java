import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * HOST_ONLY negative transport/IPC tests. MockKafkaGuest below is a TEST
 * DOUBLE, never an Atto runtime, never a production data store.
 * Successful results are not Atto guest execution or Kafka interoperability.
 */
public final class KafkaBridgeHostTest {
    private static int checks;
    private static final HexFormat HEX = HexFormat.of();
    private KafkaBridgeHostTest() { }

    private static void ok(boolean condition, String label) {
        if (!condition) throw new AssertionError(label);
        checks++;
    }

    private static void string(ByteArrayOutputStream b, String s) {
        byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
        KafkaWire.putI16(b, utf8.length);
        b.writeBytes(utf8);
    }

    private static byte[] kafkaRequest(int api, int ver, int corr, byte[] body) throws Exception {
        ByteArrayOutputStream p = new ByteArrayOutputStream();
        KafkaWire.putI16(p, api);
        KafkaWire.putI16(p, ver);
        KafkaWire.putI32(p, corr);
        string(p, "host-only-test");
        p.writeBytes(body);
        return KafkaWire.requestFrame(p.toByteArray());
    }

    private static byte[] produce(byte[] batch, String tx) throws Exception {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        if (tx == null) KafkaWire.putI16(b, -1);
        else string(b, tx);
        KafkaWire.putI16(b, 1);
        KafkaWire.putI32(b, 1000);
        KafkaWire.putI32(b, 1);
        string(b, "events");
        KafkaWire.putI32(b, 1);
        KafkaWire.putI32(b, 0);
        KafkaWire.putI32(b, batch.length);
        b.writeBytes(batch);
        return b.toByteArray();
    }

    private static byte[] fetch(long offset) throws Exception {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        KafkaWire.putI32(b, -1);
        KafkaWire.putI32(b, 100);
        KafkaWire.putI32(b, 1);
        KafkaWire.putI32(b, 128 * 1024);
        b.write(0); // read_uncommitted
        KafkaWire.putI32(b, 1); string(b, "events");
        KafkaWire.putI32(b, 1); KafkaWire.putI32(b, 0);
        KafkaWire.putI64(b, offset); KafkaWire.putI32(b, 128 * 1024);
        return b.toByteArray();
    }

    private static byte[] offsets(long when) throws Exception {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        KafkaWire.putI32(b, -1); KafkaWire.putI32(b, 1);
        string(b, "events"); KafkaWire.putI32(b, 1);
        KafkaWire.putI32(b, 0); KafkaWire.putI64(b, when);
        return b.toByteArray();
    }

    private static byte[] exchange(Socket socket, int key, int ver, int corr, byte[] payload) throws Exception {
        socket.getOutputStream().write(kafkaRequest(key, ver, corr, payload));
        socket.getOutputStream().flush();
        byte[] frame = KafkaWire.readFrame(socket.getInputStream());
        if (frame == null) throw new EOFException("server closed unexpectedly");
        KafkaWire.Cursor cursor = new KafkaWire.Cursor(frame);
        ok(cursor.i32() == corr, "correlation ID");
        return cursor.remainingBytes();
    }

    private static void rejected(Socket socket, int key, int ver, int corr, byte[] payload) throws Exception {
        try {
            socket.getOutputStream().write(kafkaRequest(key, ver, corr, payload));
            socket.getOutputStream().flush();
            byte[] response = KafkaWire.readFrame(socket.getInputStream());
            ok(response == null, "unsupported operation must close, not ACK");
        } catch (SocketTimeoutException timeout) {
            throw new AssertionError("socket timeout does not prove fail-closed rejection", timeout);
        } catch (IOException expected) {
            checks++;
        }
    }

    private static Socket connect(int port) throws Exception {
        Socket s = new Socket("127.0.0.1", port);
        s.setSoTimeout(2000);
        return s;
    }

    private static final class Running implements AutoCloseable {
        final Process process;
        final int port;

        Running(String mode) throws Exception { this(mode, null); }

        Running(String mode, Path durableDir) throws Exception {
            try (ServerSocket reservation = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
                port = reservation.getLocalPort();
            }
            String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            String cp = System.getProperty("java.class.path");
            ArrayList<String> command = new ArrayList<>(List.of(
                    java, "-cp", cp, "KafkaAttoTcpBridge", Integer.toString(port)));
            if (durableDir != null) {
                command.add("--durable-dir");
                command.add(durableDir.toString());
            }
            command.addAll(List.of("--", java, "-cp", cp, "KafkaBridgeHostTest",
                    "test-guest-" + mode));
            process = new ProcessBuilder(command)
                    .redirectError(ProcessBuilder.Redirect.INHERIT).start();
            for (int i = 0; i < 100; i++) {
                if (!process.isAlive()) throw new AssertionError("host bridge exited before listening");
                try (Socket ignored = connect(port)) { return; }
                catch (IOException retry) { Thread.sleep(25); }
            }
            throw new AssertionError("host bridge did not bind loopback");
        }

        @Override public void close() {
            process.destroyForcibly();
            try { process.waitFor(2, TimeUnit.SECONDS); }
            catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
        }
    }

    private static long ackBase(byte[] payload) throws Exception {
        KafkaWire.Cursor c = new KafkaWire.Cursor(payload);
        ok(c.i32() == 1, "Produce topic count");
        ok("events".equals(c.legacyString(false, 249)), "Produce topic");
        ok(c.i32() == 1 && c.i32() == 0 && c.i16() == 0, "Produce partition/error");
        return c.i64();
    }

    private static long latest(int port) throws Exception {
        try (Socket s = connect(port)) {
            KafkaWire.Cursor c = new KafkaWire.Cursor(exchange(s, 2, 1, 109, offsets(-1)));
            ok(c.i32() == 1 && "events".equals(c.legacyString(false, 249)), "offset topic");
            ok(c.i32() == 1 && c.i32() == 0 && c.i16() == 0, "offset partition");
            c.i64();
            long next = c.i64();
            c.atEnd();
            return next;
        }
    }

    private static void happyAndNegative() throws Exception {
        try (Running server = new Running("normal")) {
            try (Socket s = connect(server.port)) {
                byte[] ack = exchange(s, 0, 3, 1, produce(KafkaWireTest.validBatch(), null));
                ok(ackBase(ack) == 0, "actor-authoritative first offset zero");
                KafkaWire.Cursor f = new KafkaWire.Cursor(exchange(s, 1, 4, 2, fetch(0)));
                ok(f.i32() == 0 && f.i32() == 1, "Fetch throttle/topics");
                ok("events".equals(f.legacyString(false, 249)), "Fetch topic");
                ok(f.i32() == 1 && f.i32() == 0 && f.i16() == 0, "Fetch partition/error");
                ok(f.i64() == 1 && f.i64() == 1 && f.i32() == 0, "Fetch high watermark");
                byte[] returned = f.nullableBytes(KafkaWire.MAX_FRAME);
                ok(returned != null && KafkaWire.parseBatches(returned).size() == 1, "Fetch valid batch");
                ok(ByteBuffer.wrap(returned).order(ByteOrder.BIG_ENDIAN).getLong(0) == 0, "Fetch base offset");
                f.atEnd();
            }
            ok(latest(server.port) == 1, "latest returns current actor offset");
            try (Socket reject = connect(server.port)) {
                rejected(reject, 0, 3, 3, produce(KafkaWireTest.validBatch(), "tx-not-supported"));
            }
            ok(latest(server.port) == 1, "rejected transaction cannot change actor log");
            byte[] allIsr = produce(KafkaWireTest.validBatch(), null);
            allIsr[2] = (byte) 0xff;
            allIsr[3] = (byte) 0xff;
            try (Socket reject = connect(server.port)) {
                rejected(reject, 0, 3, 4, allIsr);
            }
            ok(latest(server.port) == 1, "acks=all cannot bypass missing replication");
            try (Socket reject = connect(server.port)) {
                rejected(reject, 1, 4, 5, fetch(99));
            }
            try (Socket reject = connect(server.port)) {
                byte[] malformed = produce(KafkaWireTest.validBatch(), null);
                malformed[2] = 0;
                malformed[3] = 2; // invalid acks
                rejected(reject, 0, 3, 7, malformed);
            }
            byte[] idempotent = KafkaWireTest.validBatch();
            java.util.Arrays.fill(idempotent, 43, 51, (byte) 0); // producer ID 0
            KafkaWireTest.recalcCrc(idempotent);
            try (Socket reject = connect(server.port)) {
                rejected(reject, 0, 3, 8, produce(idempotent, null));
            }
            byte[] control = KafkaWireTest.validBatch();
            control[22] = 0x20;
            KafkaWireTest.recalcCrc(control);
            try (Socket reject = connect(server.port)) {
                rejected(reject, 0, 3, 9, produce(control, null));
            }
            byte[] readCommitted = fetch(0);
            readCommitted[16] = 1;
            try (Socket reject = connect(server.port)) {
                rejected(reject, 1, 4, 10, readCommitted);
            }
            try (Socket reject = connect(server.port)) {
                rejected(reject, 2, 1, 11, offsets(0x0000_0001_ffff_ffffL));
            }
            ok(latest(server.port) == 1, "unsupported mode and long timestamps cannot mutate log");
            ExecutorService pool = Executors.newFixedThreadPool(4);
            try {
                List<Future<Long>> futures = new ArrayList<>();
                for (int i = 0; i < 16; i++) {
                    final int corr = 200 + i;
                    futures.add(pool.submit(() -> {
                        try (Socket s = connect(server.port)) {
                            return ackBase(exchange(s, 0, 3, corr, produce(KafkaWireTest.validBatch(), null)));
                        }
                    }));
                }
                Set<Long> offsets = new HashSet<>();
                for (Future<Long> f : futures) offsets.add(f.get(4, TimeUnit.SECONDS));
                ok(offsets.size() == 16, "concurrent requests have distinct actor offsets");
                for (long v = 1; v <= 16; v++) ok(offsets.contains(v), "no offset gap or duplicate");
                ok(latest(server.port) == 17, "17 actor-owned appends");
                try (Socket seek = connect(server.port)) {
                    KafkaWire.Cursor selected = new KafkaWire.Cursor(exchange(seek, 1, 4,
                            222, fetch(16)));
                    ok(selected.i32() == 0 && selected.i32() == 1,
                            "bounded fetch throttle/topics");
                    ok("events".equals(selected.legacyString(false, 249)),
                            "bounded fetch topic");
                    ok(selected.i32() == 1 && selected.i32() == 0 && selected.i16() == 0,
                            "bounded fetch partition");
                    ok(selected.i64() == 17 && selected.i64() == 17,
                            "bounded fetch high watermark");
                    ok(selected.i32() == 0, "bounded fetch aborted transactions");
                    byte[] wire = selected.nullableBytes(KafkaWire.MAX_FRAME);
                    ok(wire != null && KafkaWire.parseBatches(wire).size() == 1,
                            "only requested suffix record returned");
                    ok(ByteBuffer.wrap(wire).order(ByteOrder.BIG_ENDIAN).getLong(0) == 16,
                            "bounded fetch honors offset 16");
                    selected.atEnd();
                }
            } finally {
                pool.shutdownNow();
            }
        }
    }

    private static void brokenGuest(String mode) throws Exception {
        try (Running server = new Running(mode)) {
            if (mode.equals("duplicate")) {
                try (Socket s = connect(server.port)) {
                    ok(ackBase(exchange(s, 0, 3, 19, produce(KafkaWireTest.validBatch(), null))) == 0,
                            "first actor offset");
                    rejected(s, 0, 3, 20, produce(KafkaWireTest.validBatch(), null));
                }
            } else if (mode.equals("bad-ack")) {
                try (Socket s = connect(server.port)) {
                    rejected(s, 0, 3, 21, produce(KafkaWireTest.validBatch(), null));
                }
            } else if (mode.equals("bad-hex") || mode.equals("missing")) {
                try (Socket s = connect(server.port)) {
                    ok(ackBase(exchange(s, 0, 3, 22, produce(KafkaWireTest.validBatch(), null))) == 0,
                            "mock append before corrupt fetch");
                    rejected(s, 1, 4, 23, fetch(0));
                }
            }
        }
    }

    private static void durableDoubleRecovery() throws Exception {
        Path dir = java.nio.file.Files.createTempDirectory("atto-kafka-host-disk-");
        try {
            try (Running first = new Running("normal", dir)) {
                try (Socket client = connect(first.port)) {
                    ok(ackBase(exchange(client, 0, 3, 400, produce(KafkaWireTest.validBatch(), null)))
                            == 0L, "fsynced first actor reservation");
                    ok(ackBase(exchange(client, 0, 3, 401, produce(KafkaWireTest.validBatch(), null)))
                            == 1L, "fsynced second actor reservation");
                }
            }
            try (Running restarted = new Running("normal", dir)) {
                ok(latest(restarted.port) == 2, "recovery preserved actor offset");
                try (Socket client = connect(restarted.port)) {
                    ok(ackBase(exchange(client, 0, 3, 402,
                            produce(KafkaWireTest.validBatch(), null))) == 2L,
                            "restart append offset continuity");
                }
            }
            try (var names = java.nio.file.Files.list(dir)) {
                Path segment = names.filter(p -> p.toString().endsWith(".seg"))
                        .findFirst().orElseThrow();
                try (var ch = java.nio.channels.FileChannel.open(segment,
                        java.nio.file.StandardOpenOption.WRITE)) {
                    ch.write(ByteBuffer.wrap(new byte[] {42}), 21);
                    ch.force(true);
                }
            }
            try (Running shouldFail = new Running("normal", dir)) {
                throw new AssertionError("corrupt disk must prevent listener startup");
            } catch (AssertionError denied) {
                ok(denied.getMessage().contains("before listening"),
                        "corrupt disk denied listener before TCP bind");
            }
        } finally {
            try (var paths = java.nio.file.Files.walk(dir)) {
                for (Path p : paths.sorted(java.util.Comparator.reverseOrder()).toList())
                    java.nio.file.Files.deleteIfExists(p);
            }
        }
    }

    /** Strictly a test double; not part of the actual Atto guest or broker. */
    private static void fakeGuest(String mode) throws Exception {
        BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.US_ASCII));
        PrintWriter out = new PrintWriter(System.out, true, StandardCharsets.US_ASCII);
        ArrayList<String> batches = new ArrayList<>();
        int cursor = 0;
        String staged = null;
        boolean durableMode = false;
        boolean seeking = false;
        int seekValue = 0;
        int seekBits = 0;
        out.println("READY");
        for (String op; (op = reader.readLine()) != null;) {
            switch (op) {
                case "APPEND" -> {
                    if (durableMode) { out.println("ERR"); continue; }
                    String raw = reader.readLine();
                    if (raw == null || raw.length() > 2 * 64 * 1024) return;
                    try { HEX.parseHex(raw); } catch (IllegalArgumentException bad) { return; }
                    if (mode.equals("bad-ack")) { out.println("not-an-offset"); out.println("APPENDED"); continue; }
                    long offset = mode.equals("duplicate") ? 0 : batches.size();
                    batches.add(raw);
                    out.println(offset);
                    out.println("APPENDED");
                }
                case "PREPARE", "RECOVER" -> {
                    if (!durableMode) { out.println("ERR"); continue; }
                    String raw = reader.readLine();
                    if (raw == null || raw.length() > 2 * 64 * 1024) return;
                    try { HEX.parseHex(raw); } catch (IllegalArgumentException bad) { return; }
                    if (op.equals("PREPARE")) {
                        if (staged != null) { out.println("ERR"); continue; }
                        staged = raw;
                        out.println(batches.size());
                        out.println("PREPARED");
                    } else {
                        if (staged != null) { out.println("ERR"); continue; }
                        out.println(batches.size());
                        batches.add(raw);
                        out.println("RECOVERED");
                    }
                }
                case "MODE_DURABLE" -> {
                    if (durableMode || !batches.isEmpty() || staged != null) {
                        out.println("ERR"); continue;
                    }
                    durableMode = true;
                    out.println("OK");
                }
                case "COMMIT" -> {
                    if (staged == null) { out.println("ERR"); continue; }
                    batches.add(staged);
                    staged = null;
                    out.println("APPENDED");
                }
                case "HIGH_WATERMARK" -> {
                    out.println(batches.size());
                    out.println("OFFSET");
                }
                case "SEEK_BEGIN" -> {
                    if (staged != null || seeking) { out.println("ERR"); continue; }
                    seeking = true;
                    seekValue = 0;
                    seekBits = 0;
                    out.println("OK");
                }
                case "S0", "S1" -> {
                    if (!seeking || seekBits >= 17) { out.println("ERR"); continue; }
                    seekValue = seekValue * 2 + (op.equals("S1") ? 1 : 0);
                    seekBits++;
                    out.println("OK");
                }
                case "SEEK_END" -> {
                    if (!seeking || seekBits != 17 || seekValue > batches.size()) {
                        seeking = false; out.println("ERR"); continue;
                    }
                    seeking = false;
                    cursor = seekValue;
                    out.println("OK");
                }
                case "RESET" -> { cursor = 0; out.println("OK"); }
                case "NEXT" -> {
                    if (mode.equals("missing")) out.println("END");
                    else if (mode.equals("bad-hex") && cursor < batches.size()) out.println("THIS_IS_NOT_HEX");
                    else if (cursor == batches.size()) out.println("END");
                    else out.println(batches.get(cursor++));
                }
                case "STOP" -> { return; }
                default -> { out.println("ERR"); return; }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 1 && args[0].startsWith("test-guest-")) {
            fakeGuest(args[0].substring("test-guest-".length()));
            return;
        }
        happyAndNegative();
        brokenGuest("duplicate");
        brokenGuest("bad-ack");
        brokenGuest("bad-hex");
        brokenGuest("missing");
        durableDoubleRecovery();
        System.out.println("HOST_ONLY_KAFKA_BRIDGE_PASS assertions=" + checks
                + " actor=TEST_DOUBLE ATTO_GUEST=NOT_EXECUTED");
    }
}
