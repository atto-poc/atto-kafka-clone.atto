import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * EXPERIMENTAL / NOT_EXECUTED WITH ATTO: loopback-only, ephemeral Kafka v0-v4
 * binary TCP adapter. The child Atto actor exclusively owns records/offsets.
 * The host decodes requests, rewrites Kafka batch base-offset fields (not CRC),
 * and returns responses using actor-issued offsets. There is NO Java log map.
 *
 * Requires a real compiled/working `guest/kafka_partition_stdio.atto` process.
 * Fail closed rather than ever treating the host as a durable Kafka broker.
 */
public final class KafkaAttoTcpBridge {
    private static final int MAX_CLIENTS = 16;
    // Kafka metadata + ApiVersions + 10k+ sequential Produce can share one
    // TCP connection. A 10k request limit severed that legitimate connection.
    // Retain a finite cap, independent of actor record quotas.
    private static final int MAX_CONNECTION_FRAMES = 200_000;
    private static final int MAX_GUEST_BATCH = 64 * 1024;
    private static final int MAX_LOG_BYTES = 8 * 1024 * 1024;
    private static final int MAX_RECORDS = 4096;
    private static final long IPC_TIMEOUT_MS = 10_000;
    private static final HexFormat HEX = HexFormat.of();
    private static final String TOPIC = "events";
    private static final int PARTITION = 0;
    private static final int NODE = 1;

    private KafkaAttoTcpBridge() { }

    /** Rust file syscall process. Not an offset allocator or Kafka ACK authority. */
    // Package-private for tests; public bridge CLI has no fault parameters.
    static final class Disk implements AutoCloseable {
        private final Process process;
        private final BufferedReader in;
        private final BufferedWriter out;
        private final AtomicBoolean closed = new AtomicBoolean();
        private long next;
        private long epoch;
        Disk(String binary, String directory) throws IOException {
            this(binary, directory, null);
        }
        // Only a test-only binary compiled with Cargo feature fault-injection
        // recognizes this environment variable. Production binary ignores it.
        Disk(String binary, String directory, String testFault) throws IOException {
            this(binary, directory, testFault, null);
        }
        // Only package-private tests may provide an fsync-gate directory;
        // production bridge main never calls this constructor.
        Disk(String binary, String directory, String testFault, String testGateDir)
                throws IOException {
            if (binary.isBlank() || directory.isBlank()) throw new IOException("missing durable storage path");
            ProcessBuilder builder = new ProcessBuilder(binary, "--data-dir", directory)
                    .redirectError(ProcessBuilder.Redirect.INHERIT);
            if (testFault != null) builder.environment().put("ATTO_KAFKA_TEST_FAULT", testFault);
            if (testGateDir != null) builder.environment().put("ATTO_KAFKA_TEST_GATE_DIR", testGateDir);
            process = builder.start();
            in = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.US_ASCII));
            out = new BufferedWriter(new OutputStreamWriter(process.getOutputStream(), StandardCharsets.US_ASCII));
            try {
                String greeting = line();
                if (!greeting.matches("RECOVERED (0|[1-9][0-9]{0,17}) (0|[1-9][0-9]{0,17})"))
                    throw new IOException("invalid Rust recovery receipt");
                String[] parts = greeting.split(" ");
                next = Long.parseLong(parts[1]);
                long previousEpoch = Long.parseLong(parts[2]);
                if (next > 100_000 || previousEpoch < 0 || previousEpoch >= Integer.MAX_VALUE)
                    throw new IOException("recovered offset or epoch unsupported");
                // This bridge is the trusted supervisor. Epoch must be strictly
                // increasing, and Rust persists it under the OS writer lock
                // BEFORE authorizing any append/commit receipt.
                epoch = previousEpoch + 1;
                write("ACTIVATE " + epoch);
                if (!("ACTIVE " + epoch).equals(line()))
                    throw new IOException("Rust storage did not durably activate supervisor epoch");
                if (!process.isAlive()) throw new IOException("Rust disk primitive exited");
            } catch (Exception error) {
                close(); throw new IOException("durable storage bootstrap rejected", error);
            }
        }
        private String line() throws IOException {
            StringBuilder s = new StringBuilder();
            while (s.length() <= 2 * MAX_GUEST_BATCH + 128) {
                int ch = in.read();
                if (ch < 0) throw new IOException("Rust disk primitive closed IPC");
                if (ch == '\n') return s.toString();
                if (ch < 32 || ch > 126) throw new IOException("invalid disk IPC byte");
                s.append((char)ch);
            }
            throw new IOException("oversized disk response");
        }
        private void write(String value) throws IOException {
            if (value.indexOf('\n') >= 0 || value.indexOf('\r') >= 0)
                throw new IOException("invalid IPC command");
            out.write(value); out.write('\n'); out.flush();
        }
        synchronized long next() { return next; }
        synchronized long epoch() { return epoch; }
        synchronized void append(long offset, byte[] input) throws IOException {
            if (closed.get() || !process.isAlive() || next != offset)
                throw new IOException("stale actor-issued append offset");
            byte[] batch = input.clone();
            // Kafka magic-2 CRC excludes baseOffset; the actor supplied it.
            ByteBuffer.wrap(batch).order(ByteOrder.BIG_ENDIAN).putLong(0, offset);
            try {
                write("APPEND " + offset + " " + epoch + " " + HEX.formatHex(batch));
                if (!("SYNCED " + offset + " " + epoch).equals(line()))
                    throw new IOException("missing exact Rust fsync+epoch receipt");
                next++;
            } catch (IOException error) { close(); throw error; }
        }
        synchronized byte[] read(long offset) throws IOException {
            if (closed.get() || !process.isAlive() || offset < 0 || offset > next)
                throw new IOException("invalid durable disk read");
            try {
                write("READ " + offset + " " + epoch);
                String response = line();
                if (("END " + epoch).equals(response)) {
                    if (offset != next) throw new IOException("missing committed record");
                    return null;
                }
                String prefix = "BATCH " + epoch + " ";
                if (!response.startsWith(prefix)) throw new IOException("invalid disk batch epoch");
                byte[] batch;
                try { batch = HEX.parseHex(response.substring(prefix.length())); }
                catch (IllegalArgumentException e) { throw new IOException("bad disk hex", e); }
                List<KafkaWire.Batch> check = KafkaWire.parseBatches(batch);
                if (check.size() != 1 || check.get(0).baseOffset() != offset
                        || check.get(0).recordCount() != 1
                        || check.get(0).lastOffsetDelta() != 0)
                    throw new IOException("disk offset/record mismatch");
                return batch;
            } catch (IOException error) { close(); throw error; }
        }
        @Override public void close() {
            if (!closed.compareAndSet(false, true)) return;
            process.destroyForcibly();
            // Concurrent disk.append may be blocked on the same reader monitor.
            // Wait for actual child termination BEFORE closing either pipe.
            // If the kernel process is unkillable, its OS writer lease remains
            // held and the next supervisor must refuse activation.
            boolean stopped = false;
            try { stopped = process.waitFor(5, TimeUnit.SECONDS); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            if (!stopped) {
                System.err.println("ATK3_DISK_PROCESS_UNQUIESCED=YES; writer lease remains held");
                return;
            }
            try { in.close(); } catch (IOException ignored) { }
            try { out.close(); } catch (IOException ignored) { }
        }
    }

    // Package-private, test-only lifecycle hooks with no public TCP/CLI flag.
    enum GuestFault { AfterPrepare, BeforeCommit, AfterCommit }
    @FunctionalInterface interface GuestFaultHook {
        void at(GuestFault phase) throws IOException;
    }
    private static final GuestFaultHook NO_GUEST_FAULTS = phase -> { };

    static final class Guest implements AutoCloseable {
        private final Process process;
        private final BufferedReader in;
        private final BufferedWriter out;
        private final Disk disk;
        private final GuestFaultHook faultHook;
        private final ExecutorService ordered;
        private final AtomicBoolean closed = new AtomicBoolean();
        private long admittedBytes = 0;
        private long expectedNextOffset = 0; // validation witness only; Atto actor allocates offsets

        Guest(List<String> command, Disk disk) throws Exception {
            this(command, disk, NO_GUEST_FAULTS);
        }
        Guest(List<String> command, Disk disk, GuestFaultHook faultHook) throws Exception {
            this.disk = disk;
            if (faultHook == null) throw new IOException("null guest fault hook");
            this.faultHook = faultHook;
            if (command == null || command.isEmpty()) throw new IOException("missing Atto guest command");
            process = new ProcessBuilder(command).start();
            in = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.US_ASCII));
            out = new BufferedWriter(new OutputStreamWriter(process.getOutputStream(), StandardCharsets.US_ASCII));
            ordered = java.util.concurrent.Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "atto-kafka-ipc");
                t.setDaemon(true);
                return t;
            });
            Thread errors = new Thread(() -> {
                try (InputStream stream = process.getErrorStream()) {
                    byte[] buf = new byte[512];
                    int n;
                    long total = 0;
                    while ((n = stream.read(buf)) >= 0) {
                        if (total < 16_384) {
                            int allowed = (int) Math.min(n, 16_384 - total);
                            System.err.write(buf, 0, allowed);
                            total += allowed;
                        }
                    }
                } catch (IOException ignored) { }
            }, "atto-kafka-guest-stderr");
            errors.setDaemon(true);
            errors.start();
            try {
                String ready = execute(() -> {
                    String hello = line();
                    if (disk == null) return hello;
                    if (!"BOOTSTRAP".equals(hello)) throw new IOException("actor bootstrap missing");
                    // Bind actor-owned private generation state before any
                    // recovery or producer ingress; actor never parses host
                    // offsets and cannot update generation after SEAL.
                    write("EPOCH_BIND");
                    write(Long.toString(disk.epoch()));
                    if (!"EPOCH_BOUND".equals(line()))
                        throw new IOException("Atto actor refused activation epoch");
                    long remaining = disk.next();
                    for (long unit : new long[]{1000, 100, 10, 1}) {
                        while (remaining >= unit) {
                            write("RESTORE_" + unit);
                            if (!"RESTORED".equals(line())) throw new IOException("actor restore rejected");
                            remaining -= unit;
                        }
                    }
                    write("SEAL");
                    if (!"SEALED".equals(line())) throw new IOException("actor seal rejected");
                    String value = line();
                    if (!"READY".equals(value)) throw new IOException("actor not READY");
                    expectedNextOffset = disk.next();
                    if (durableWatermarkRaw() != expectedNextOffset)
                        throw new IOException("actor recovery mismatch");
                    return value;
                }, 20_000);
                if (!"READY".equals(ready) || !process.isAlive())
                    throw new IOException("Atto actor guest failed startup");
            } catch (Exception failure) {
                close();
                throw failure;
            }
        }

        private String line() throws IOException {
            StringBuilder b = new StringBuilder();
            while (b.length() <= 2 * MAX_GUEST_BATCH + 128) {
                int ch = in.read();
                if (ch < 0) throw new IOException("Atto guest closed IPC");
                if (ch == '\n') return b.toString();
                if (ch < 32 || ch > 126) throw new IOException("bad Atto IPC byte");
                b.append((char) ch);
            }
            throw new IOException("oversize Atto IPC response");
        }

        private void write(String value) throws IOException {
            if (value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0)
                throw new IOException("invalid IPC value");
            out.write(value); out.write('\n'); out.flush();
        }

        private <T> T execute(Callable<T> action, long timeout) throws IOException {
            if (closed.get() || !process.isAlive()) throw new IOException("Atto guest not available");
            Future<T> future = ordered.submit(action);
            try {
                return future.get(timeout, TimeUnit.MILLISECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                close();
                throw new IOException("Atto guest interrupted", interrupted);
            } catch (ExecutionException | TimeoutException failed) {
                close();
                throw new IOException("Atto IPC failed/expired (fail closed)", failed);
            }
        }

        long append(byte[] batch) throws IOException {
            if (batch.length == 0 || batch.length > MAX_GUEST_BATCH)
                throw new IOException("Atto batch exceeds bounded IPC cap");
            return execute(() -> {
                if ((disk == null && admittedBytes > MAX_LOG_BYTES - batch.length)
                        || expectedNextOffset >= (disk == null ? MAX_RECORDS : 100_000))
                    throw new IOException("Atto append quota exceeded");
                write("APPEND");
                write(HEX.formatHex(batch));
                String offsetLine = line();
                String actorEpoch = disk == null ? null : line();
                String ack = line();
                if (!offsetLine.matches("(0|[1-9][0-9]{0,17})"))
                    throw new IOException("invalid Atto candidate offset");
                long offset;
                try { offset = Long.parseLong(offsetLine); }
                catch (NumberFormatException invalid) { throw new IOException("bad Atto offset", invalid); }
                if (offset != expectedNextOffset)
                    throw new IOException("Atto actor offset discontinuity: fail closed");
                if (disk == null) {
                    if (!"APPENDED".equals(ack)) throw new IOException("bad ephemeral ACK");
                } else {
                    if (!"PREPARED".equals(ack)
                            || !Long.toString(disk.epoch()).equals(actorEpoch))
                        throw new IOException("durable actor PREPARED epoch mismatch");
                    faultHook.at(GuestFault.AfterPrepare);
                    disk.append(offset, batch); // Rust fsync must precede actor COMMIT
                    faultHook.at(GuestFault.BeforeCommit);
                    write("COMMIT");
                    write(Long.toString(disk.epoch()));
                    if (!"APPENDED".equals(line()))
                        throw new IOException("Atto actor did not commit after durable fsync");
                    faultHook.at(GuestFault.AfterCommit);
                }
                expectedNextOffset++; // continuity witness, not an allocator
                admittedBytes += batch.length;
                return offset;
            }, IPC_TIMEOUT_MS);
        }

        private long durableWatermarkRaw() throws IOException {
            write("WATERMARK");
            String candidate = line();
            if (!candidate.matches("(0|[1-9][0-9]{0,17})"))
                throw new IOException("invalid Atto actor watermark");
            long value;
            try { value = Long.parseLong(candidate); }
            catch (NumberFormatException bad) { throw new IOException("watermark overflow", bad); }
            if (!"WATERMARK".equals(line()) || value != expectedNextOffset
                    || value != disk.next()) throw new IOException("actor/disk mismatch");
            return value;
        }
        long watermark() throws IOException {
            if (disk == null) return snapshot().size();
            return execute(this::durableWatermarkRaw, IPC_TIMEOUT_MS);
        }
        List<byte[]> range(long from, int maxBytes, long highWatermark) throws IOException {
            if (disk == null) return snapshot();
            return execute(() -> {
                if (from < 0 || from > highWatermark || highWatermark > expectedNextOffset
                        || maxBytes < 0 || maxBytes > MAX_LOG_BYTES)
                    throw new IOException("invalid authorized disk range");
                ArrayList<byte[]> result = new ArrayList<>();
                int bytes = 0;
                for (long offset = from; offset < highWatermark && result.size() < 128; offset++) {
                    byte[] batch = disk.read(offset);
                    if (batch == null) throw new IOException("missing disk batch");
                    if (batch.length > maxBytes - bytes) break;
                    result.add(batch); bytes += batch.length;
                }
                return List.copyOf(result);
            }, IPC_TIMEOUT_MS);
        }

        List<byte[]> snapshot() throws IOException {
            return execute(() -> {
                write("RESET");
                if (!"OK".equals(line())) throw new IOException("Atto RESET failed");
                ArrayList<byte[]> values = new ArrayList<>();
                int used = 0;
                for (int i = 0; i <= MAX_RECORDS; i++) {
                    write("NEXT");
                    String reply = line();
                    if ("END".equals(reply)) {
                        if (values.size() != expectedNextOffset)
                            throw new IOException("Atto snapshot lost/mismatched records");
                        return List.copyOf(values);
                    }
                    if ("ERR".equals(reply) || (reply.length() & 1) != 0
                            || reply.length() > MAX_GUEST_BATCH * 2)
                        throw new IOException("invalid Atto record reply");
                    byte[] bytes;
                    try { bytes = HEX.parseHex(reply); }
                    catch (IllegalArgumentException failure) {
                        throw new IOException("bad Atto record encoding", failure);
                    }
                    if (bytes.length < 61 || bytes.length > MAX_GUEST_BATCH)
                        throw new IOException("invalid stored Atto record size");
                    try {
                        List<KafkaWire.Batch> records = KafkaWire.parseBatches(bytes);
                        if (records.size() != 1 || records.get(0).recordCount() != 1
                                || records.get(0).lastOffsetDelta() != 0)
                            throw new IOException("unexpected Atto batch layout");
                    } catch (KafkaWire.Malformed malformed) {
                        throw new IOException("corrupt Atto record", malformed);
                    }
                    used += bytes.length;
                    if (used > MAX_LOG_BYTES) throw new IOException("Atto log read quota exceeded");
                    values.add(bytes);
                }
                throw new IOException("Atto record count quota exceeded");
            }, IPC_TIMEOUT_MS);
        }

        @Override public void close() {
            if (!closed.compareAndSet(false, true)) return;
            ordered.shutdownNow();
            // Fence actor authority before quiescing its physical worker.
            // Do not close buffered readers while async IPC may still be active.
            process.destroyForcibly();
            if (disk != null) disk.close();
            boolean stopped = false;
            try { stopped = process.waitFor(5, TimeUnit.SECONDS); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            if (!stopped) {
                System.err.println("ATK3_ACTOR_PROCESS_UNQUIESCED=YES");
                return;
            }
            try { in.close(); } catch (IOException ignored) { }
            try { out.close(); } catch (IOException ignored) { }
        }
    }

    private static boolean compatible(KafkaWire.Request r, int key, int version) {
        return r.apiKey() == key && r.apiVersion() == version;
    }

    /** ApiVersions advertises only the exact implemented subset; no fake capabilities. */
    public static byte[] versions(KafkaWire.Request request) throws KafkaWire.Malformed {
        KafkaRequests.apiVersions(request);
        final int[][] apis = {{0, 3, 3}, {1, 4, 4}, {2, 1, 1}, {3, 1, 1}, {18, 0, 4}};
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        KafkaWire.putI16(out, 0);
        boolean flexible = request.apiVersion() >= 3;
        if (flexible) KafkaWire.putUnsigned(out, apis.length + 1);
        else KafkaWire.putI32(out, apis.length);
        for (int[] api : apis) {
            KafkaWire.putI16(out, api[0]);
            KafkaWire.putI16(out, api[1]);
            KafkaWire.putI16(out, api[2]);
            if (flexible) KafkaWire.putUnsigned(out, 0);
        }
        if (request.apiVersion() >= 1) KafkaWire.putI32(out, 0);
        if (flexible) KafkaWire.putUnsigned(out, 0);
        return KafkaWire.responseFrame(request, out.toByteArray());
    }

    private static byte[] handle(KafkaWire.Request request, Guest guest, int port)
            throws IOException {
        if (request.apiKey() == 18) return versions(request);

        if (compatible(request, 3, 0) || compatible(request, 3, 1)) {
            KafkaRequests.Metadata meta = KafkaRequests.metadataV0(request.body());
            if (!meta.allTopics() && !meta.topics().isEmpty()
                    && (meta.topics().size() != 1 || !TOPIC.equals(meta.topics().get(0))))
                throw new KafkaWire.Malformed("only events topic exists");
            return KafkaWire.responseFrame(request, request.apiVersion() == 0
                    ? KafkaResponses.metadataV0(TOPIC, PARTITION, "127.0.0.1", port, NODE)
                    : KafkaResponses.metadataV1(TOPIC, PARTITION, "127.0.0.1", port, NODE));
        }
        if (compatible(request, 0, 3)) {
            KafkaRequests.Produce produce = KafkaRequests.produceV3(request.body());
            if (produce.transactionalId() != null)
                throw new KafkaWire.Malformed("transactions unsupported");
            if (produce.acks() == -1)
                throw new KafkaWire.Malformed("acks=all unsupported without ISR replication");
            if (produce.partitions().size() != 1)
                throw new KafkaWire.Malformed("only one topic/partition supported");
            KafkaRequests.ProducedPartition p = produce.partitions().get(0);
            if (!TOPIC.equals(p.topic()) || p.partition() != PARTITION)
                throw new KafkaWire.Malformed("unknown partition");
            List<KafkaWire.Batch> batches = KafkaWire.parseBatches(p.recordBatches());
            if (batches.size() != 1 || batches.get(0).recordCount() != 1
                    || batches.get(0).lastOffsetDelta() != 0)
                throw new KafkaWire.Malformed("only one record per batch supported");
            if (batches.get(0).producerId() != -1)
                throw new KafkaWire.Malformed("idempotent producers not supported");
            if ((batches.get(0).attributes() & 0x30) != 0)
                throw new KafkaWire.Malformed("transaction/control batch unsupported");
            long offset = guest.append(p.recordBatches());
            if (produce.acks() == 0) return null; // protocol: no response
            return KafkaWire.responseFrame(request, KafkaResponses.produceV3(
                    TOPIC, PARTITION, (short) 0, offset, -1));
        }
        if (compatible(request, 1, 4)) {
            KafkaRequests.Fetch fetch = KafkaRequests.fetchV4(request.body());
            if (fetch.replicaId() != -1 || fetch.isolationLevel() != 0
                    || fetch.partitions().size() != 1)
                throw new KafkaWire.Malformed("only consumer fetch supported");
            KafkaRequests.FetchedPartition p = fetch.partitions().get(0);
            if (!TOPIC.equals(p.topic()) || p.partition() != PARTITION)
                throw new KafkaWire.Malformed("unknown partition");
            long highWatermark = guest.watermark();
            if (p.offset() > highWatermark)
                throw new KafkaWire.Malformed("fetch offset out of range");
            List<byte[]> snapshots = guest.range(p.offset(),
                    Math.max(0, Math.min(p.maxBytes(), fetch.maxBytes())), highWatermark);
            ByteArrayOutputStream batches = new ByteArrayOutputStream();
            for (int i = 0; i < snapshots.size(); i++) {
                long recordOffset = guest.disk == null ? i : p.offset() + i;
                if (recordOffset < p.offset()) continue;
                byte[] record = snapshots.get(i).clone();
                ByteBuffer.wrap(record).order(ByteOrder.BIG_ENDIAN).putLong(0, recordOffset);
                if (record.length > p.maxBytes() - batches.size() ||
                        record.length > fetch.maxBytes() - batches.size()) break;
                batches.writeBytes(record);
            }
            byte[] visible = batches.size() == 0 ? null : batches.toByteArray();
            return KafkaWire.responseFrame(request, KafkaResponses.fetchV4(
                    TOPIC, PARTITION, (short) 0, highWatermark, highWatermark,
                    List.of(), visible));
        }
        if (compatible(request, 2, 1)) {
            KafkaRequests.ListOffsets offsets = KafkaRequests.listOffsetsV1(request.body());
            if (offsets.partitions().size() != 1)
                throw new KafkaWire.Malformed("only one partition supported");
            KafkaRequests.OffsetQuery p = offsets.partitions().get(0);
            if (!TOPIC.equals(p.topic()) || p.partition() != PARTITION)
                throw new KafkaWire.Malformed("unknown partition");
            long next = guest.watermark();
            long resolved;
            if (p.timestamp() == -1L) resolved = next;
            else if (p.timestamp() == -2L) resolved = 0L;
            else throw new KafkaWire.Malformed("timestamp lookup unsupported");
            return KafkaWire.responseFrame(request, KafkaResponses.listOffsetsV1(
                    TOPIC, PARTITION, (short) 0, -1, resolved));
        }
        throw new KafkaWire.Malformed("unsupported Kafka API/version");
    }

    private static void serveClient(Socket socket, Guest guest, int port) {
        try (Socket client = socket) {
            client.setSoTimeout(8_000);
            for (int n = 0; n < MAX_CONNECTION_FRAMES; n++) {
                byte[] frame = KafkaWire.readFrame(client.getInputStream());
                if (frame == null) return;
                byte[] response = handle(KafkaWire.decodeRequest(frame), guest, port);
                if (response != null) {
                    client.getOutputStream().write(response);
                    client.getOutputStream().flush();
                }
            }
            System.err.println("Kafka client reached bounded request quota; closing connection");
        } catch (IOException rejected) {
            System.err.println("Kafka client disconnected: " + rejected.getClass().getSimpleName()
                    + " reason=" + String.valueOf(rejected.getMessage()));
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 4 || !args[0].matches("[0-9]{1,5}"))
            throw new IllegalArgumentException("usage: PORT -- <guest...> or PORT --durable DIR RUST_BIN -- <guest...>");
        int port = Integer.parseInt(args[0]);
        if (port < 1 || port > 65535) throw new IllegalArgumentException("invalid port");
        boolean durable = "--durable".equals(args[1]);
        if ((durable && (args.length < 7 || !"--".equals(args[4])))
                || (!durable && !"--".equals(args[1])))
            throw new IllegalArgumentException("invalid bridge mode");
        List<String> command = Arrays.asList(args).subList(durable ? 5 : 2, args.length);
        try (Disk disk = durable ? new Disk(args[3], args[2]) : null;
             Guest guest = new Guest(command, disk);
             ServerSocket listener = new ServerSocket()) {
            // SO_REUSEADDR permits an immediate loopback restart after SIGKILL
            // and lingering TIME_WAIT sockets. It is not SO_REUSEPORT; the
            // Rust writer lock still rejects competing partition ownership.
            listener.setReuseAddress(durable);
            listener.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), port), MAX_CLIENTS);
            Semaphore clients = new Semaphore(MAX_CLIENTS);
            ThreadPoolExecutor pool = new ThreadPoolExecutor(MAX_CLIENTS, MAX_CLIENTS,
                    0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(MAX_CLIENTS),
                    new ThreadPoolExecutor.AbortPolicy());
            System.err.println((durable ? "ATTO_KAFKA_EXPERIMENTAL_DURABLE=" :
                    "ATTO_KAFKA_EXPERIMENTAL_EPHEMERAL=") + "127.0.0.1:" + port);
            try {
                while (true) {
                    Socket accepted = listener.accept();
                    if (!clients.tryAcquire()) { accepted.close(); continue; }
                    try {
                        pool.execute(() -> {
                            try { serveClient(accepted, guest, port); }
                            finally { clients.release(); }
                        });
                    } catch (java.util.concurrent.RejectedExecutionException rejected) {
                        clients.release();
                        accepted.close();
                    }
                }
            } finally {
                pool.shutdownNow();
            }
        }
    }
}
