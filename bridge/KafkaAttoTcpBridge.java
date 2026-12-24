import java.io.BufferedInputStream;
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
    // At least the 100k-offset experimental ceiling plus metadata/fetch traffic.
    // Never silently close a healthy producer at exactly 10k requests.
    private static final int MAX_REQUESTS_PER_CONNECTION = 200_000;
    private static final int MAX_GUEST_BATCH = 64 * 1024;
    private static final int MAX_LOG_BYTES = 8 * 1024 * 1024;
    private static final int MAX_RECORDS = 4096;
    private static final long IPC_TIMEOUT_MS = 10_000;
    private static final int MAX_RANGE_BYTES = 128 * MAX_GUEST_BATCH;
    private static final HexFormat HEX = HexFormat.of();
    private static final String TOPIC = "events";
    private static final int PARTITION = 0;
    private static final int NODE = 1;

    private KafkaAttoTcpBridge() { }

    /** Runtime-owned (trusted-host) generation ticket boundary. */
    interface SupervisorHooks extends AutoCloseable {
        void bind(Disk disk) throws IOException;
        CommitGuard beginIo();
        @Override void close();
    }
    /** The fsync physical loan stays live until this scope closes. */
    interface CommitGuard extends AutoCloseable {
        boolean enqueueCommit(Runnable enqueueOnly);
        /** Mandatory second fence when a queued callback actually runs. */
        boolean dispatchIfCurrent(Runnable actorIngressOnly);
        @Override void close();
    }

    /** Rust file syscall process. Not an offset allocator or Kafka ACK authority. */
    static final class Disk implements AutoCloseable {
        private final Process process;
        private final BufferedInputStream in;
        private final BufferedWriter out;
        private final AtomicBoolean closed = new AtomicBoolean();
        private String activationToken;
        private long generation;
        private long previousLogEpoch;
        private long next;
        Disk(String binary, String directory) throws IOException {
            this(binary, directory, false);
        }
        Disk(String binary, String directory, boolean runtimeManaged) throws IOException {
            if (binary.isBlank() || directory.isBlank()) throw new IOException("missing durable storage path");
            process = new ProcessBuilder(binary, "--data-dir", directory)
                    .redirectError(ProcessBuilder.Redirect.INHERIT).start();
            in = new BufferedInputStream(process.getInputStream());
            out = new BufferedWriter(new OutputStreamWriter(process.getOutputStream(), StandardCharsets.US_ASCII));
            try {
                String greeting = line();
                if (!greeting.matches("RECOVERED (0|[1-9][0-9]{0,17}) (0|[1-9][0-9]{0,17})"))
                    throw new IOException("invalid Rust recovery receipt");
                String[] parts = greeting.split(" ");
                next = Long.parseLong(parts[1]);
                previousLogEpoch = Long.parseLong(parts[2]);
                if (next > 100_000 || previousLogEpoch < 0)
                    throw new IOException("recovered offset or epoch unsupported");
                if (!runtimeManaged) {
                    byte[] tokenBytes = new byte[16];
                    new java.security.SecureRandom().nextBytes(tokenBytes);
                    String legacyToken = HEX.formatHex(tokenBytes);
                    write("FENCE " + legacyToken);
                    acceptFence(legacyToken, line());
                }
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
        /**
         * Decode one exact bounded binary storage frame. A reused four-byte
         * scratch prefix avoids temporary allocations per record; neither a
         * malformed length nor a partial payload can be treated as a batch.
         * Kafka CRC, offsets and actor watermark are checked by readRange.
         */
        static byte[] readBoundedBatch(InputStream source, byte[] lengthPrefix,
                                       int remainingBudget) throws IOException {
            if (source == null || lengthPrefix == null || lengthPrefix.length != 4
                    || remainingBudget < 0)
                throw new IOException("invalid binary decoder arguments");
            if (source.readNBytes(lengthPrefix, 0, 4) != 4)
                throw new IOException("truncated binary range length");
            int length = ByteBuffer.wrap(lengthPrefix).order(ByteOrder.BIG_ENDIAN).getInt();
            if (length < 61 || length > MAX_GUEST_BATCH || length > remainingBudget)
                throw new IOException("invalid bounded binary batch length");
            byte[] batch = source.readNBytes(length);
            if (batch.length != length)
                throw new IOException("truncated binary batch");
            return batch;
        }

        private void write(String value) throws IOException {
            if (value.indexOf('\n') >= 0 || value.indexOf('\r') >= 0)
                throw new IOException("invalid IPC command");
            out.write(value); out.write('\n'); out.flush();
        }
        synchronized long next() { return next; }
        synchronized long currentGeneration() {
            if (activationToken != null || closed.get())
                throw new IllegalStateException("already fenced or closed");
            try {
                write("EPOCH");
                String result = line();
                if (!result.matches("EPOCH (0|[1-9][0-9]{0,17})"))
                    throw new IOException("noncanonical storage epoch receipt");
                return Long.parseLong(result.substring(6));
            } catch (IOException error) { close(); throw new IllegalStateException(error); }
        }
        synchronized long fence(String token, long expectedPrevious) {
            if (activationToken != null || closed.get() || token == null ||
                    !token.matches("[0-9a-f]{32}"))
                throw new SecurityException("invalid or already bound runtime activation");
            try {
                write("FENCE " + token + " " + expectedPrevious);
                acceptFence(token, line());
                if (generation != expectedPrevious + 1)
                    throw new IOException("storage generation compare mismatch");
                return generation;
            } catch (IOException error) { close(); throw new IllegalStateException(error); }
        }
        private void acceptFence(String token, String admitted) throws IOException {
            String prefix = "FENCED " + token + " ";
            if (!admitted.startsWith(prefix) ||
                    !admitted.substring(prefix.length()).matches("[1-9][0-9]{0,17}"))
                throw new IOException("Rust failed to bind persisted supervisor generation");
            long actual = Long.parseLong(admitted.substring(prefix.length()));
            if (actual <= previousLogEpoch)
                throw new IOException("supervisor generation rolled back");
            activationToken = token;
            generation = actual;
        }
        String authority() {
            if (activationToken == null || generation <= 0)
                throw new IllegalStateException("unfenced disk access");
            return activationToken + ":" + generation;
        }
        synchronized void append(long offset, byte[] input) throws IOException {
            if (closed.get() || !process.isAlive() || next != offset)
                throw new IOException("stale actor-issued append offset");
            byte[] batch = input.clone();
            // Kafka magic-2 CRC excludes baseOffset; the actor supplied it.
            ByteBuffer.wrap(batch).order(ByteOrder.BIG_ENDIAN).putLong(0, offset);
            try {
                write("APPEND " + activationToken + " " + offset + " " + generation + " " +
                        HEX.formatHex(batch));
                if (!("SYNCED " + activationToken + " " + generation + " " + offset).equals(line()))
                    throw new IOException("missing exact Rust fsync receipt");
                next++;
            } catch (IOException error) { close(); throw error; }
        }
        synchronized byte[] read(long offset) throws IOException {
            if (closed.get() || !process.isAlive() || offset < 0 || offset > next)
                throw new IOException("invalid durable disk read");
            try {
                write("READ " + activationToken + " " + offset);
                String response = line();
                if ("END".equals(response)) {
                    if (offset != next) throw new IOException("missing committed record");
                    return null;
                }
                String prefix = "BATCH " + activationToken + " ";
                if (!response.startsWith(prefix)) throw new IOException("stale or invalid disk batch");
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
        /**
         * Fetch a bounded, CRC-validated range under one physical Rust process
         * round trip. Actor-issued watermark remains the authorization ceiling.
         * The disk helper never allocates Kafka offsets or authorizes acks.
         */
        synchronized List<byte[]> readRange(long from, int limit, int maxBytes) throws IOException {
            if (closed.get() || !process.isAlive() || activationToken == null
                    || from < 0 || from > next || limit < 0 || limit > 128
                    || maxBytes < 0 || maxBytes > MAX_RANGE_BYTES)
                throw new IOException("invalid durable range request");
            try {
                write("READ_RANGE_BIN " + activationToken + " " + from + " " + limit + " " + maxBytes);
                String prefix = "RANGE_BIN " + activationToken + " ";
                String header = line();
                if (!header.startsWith(prefix))
                    throw new IOException("missing fenced range header");
                String amount = header.substring(prefix.length());
                if (!amount.matches("(0|[1-9][0-9]{0,2})"))
                    throw new IOException("noncanonical range count");
                int count = Integer.parseInt(amount);
                if (count > limit || count > next - from)
                    throw new IOException("range exceeds authorized request");
                ArrayList<byte[]> result = new ArrayList<>(count);
                int used = 0;
                // Use one buffered byte stream for ASCII headers and binary
                // frames; mixing Reader/InputStream can desynchronize Fetches.
                byte[] lengthBytes = new byte[4];
                for (int i = 0; i < count; i++) {
                    byte[] batch = readBoundedBatch(in, lengthBytes, maxBytes - used);
                    List<KafkaWire.Batch> validated = KafkaWire.parseBatches(batch);
                    if (validated.size() != 1 || validated.get(0).baseOffset() != from + i
                            || validated.get(0).recordCount() != 1
                            || validated.get(0).lastOffsetDelta() != 0)
                        throw new IOException("range record offset or framing mismatch");
                    used += batch.length;
                    result.add(batch);
                }
                if (!("END_RANGE_BIN " + activationToken).equals(line()))
                    throw new IOException("missing fenced binary range terminator");
                return List.copyOf(result);
            } catch (IOException error) {
                close();
                throw error;
            }
        }

        @Override public void close() {
            if (!closed.compareAndSet(false, true)) return;
            process.destroyForcibly();
            // Do not report the physical writer lease as released merely
            // because a kill was requested; wait for the helper to exit.
            try {
                if (!process.waitFor(5, TimeUnit.SECONDS))
                    throw new IllegalStateException("Rust storage process did not quiesce");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while draining storage helper", interrupted);
            } finally {
                try { in.close(); } catch (IOException ignored) { }
                try { out.close(); } catch (IOException ignored) { }
            }
        }
    }

    private static final class Guest implements AutoCloseable {
        private final Process process;
        private final BufferedReader in;
        private final BufferedWriter out;
        private final Disk disk;
        private final SupervisorHooks supervisorHooks;
        private final ExecutorService ordered;
        private final ExecutorService commitPublisher;
        private final AtomicBoolean closed = new AtomicBoolean();
        private long admittedBytes = 0;
        private long expectedNextOffset = 0; // validation witness only; Atto actor allocates offsets

        Guest(List<String> command, Disk disk, SupervisorHooks supervisorHooks) throws Exception {
            this.disk = disk;
            this.supervisorHooks = supervisorHooks;
            if (command == null || command.isEmpty()) throw new IOException("missing Atto guest command");
            process = new ProcessBuilder(command).start();
            in = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.US_ASCII));
            out = new BufferedWriter(new OutputStreamWriter(process.getOutputStream(), StandardCharsets.US_ASCII));
            ordered = java.util.concurrent.Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "atto-kafka-ipc");
                t.setDaemon(true);
                return t;
            });
            // Only an enqueue runs under the runtime supervisor's generation
            // monitor; actual guest stdin I/O happens on this bounded writer.
            commitPublisher = new ThreadPoolExecutor(1, 1, 0,
                    TimeUnit.SECONDS, new ArrayBlockingQueue<>(2), r -> {
                Thread t = new Thread(r, "atto-kafka-supervisor-commit");
                t.setDaemon(true);
                return t;
            }, new ThreadPoolExecutor.AbortPolicy());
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
                    long remaining = disk.next();
                    for (long unit : new long[]{1000, 100, 10, 1}) {
                        while (remaining >= unit) {
                            write("RESTORE_" + unit);
                            if (!"RESTORED".equals(line())) throw new IOException("actor restore rejected");
                            remaining -= unit;
                        }
                    }
                    writePair("BIND", disk.authority());
                    if (!"BOUND".equals(line())) throw new IOException("Atto actor activation binding rejected");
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

        /** Both actor IPC lines are one pipe flush; the actor still sees two messages. */
        private void writePair(String first, String second) throws IOException {
            if (first.indexOf('\r') >= 0 || first.indexOf('\n') >= 0
                    || second.indexOf('\r') >= 0 || second.indexOf('\n') >= 0)
                throw new IOException("invalid IPC value");
            out.write(first); out.write('\n');
            out.write(second); out.write('\n');
            out.flush();
        }

        private <T> T execute(Callable<T> action, long timeout) throws IOException {
            if (closed.get() || !process.isAlive()) throw new IOException("Atto guest not available");
            Future<T> future = ordered.submit(action);
            try {
                return future.get(timeout, TimeUnit.MILLISECONDS);
            } catch (InterruptedException interrupted) {
                future.cancel(true);
                Thread.currentThread().interrupt();
                close();
                throw new IOException("Atto guest interrupted", interrupted);
            } catch (ExecutionException | TimeoutException failed) {
                future.cancel(true);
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
                writePair("APPEND", HEX.formatHex(batch));
                String offsetLine = line();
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
                    if (!"PREPARED".equals(ack)) throw new IOException("durable actor PREPARED missing");
                    CommitGuard ticket = supervisorHooks == null ? null : supervisorHooks.beginIo();
                    try {
                        disk.append(offset, batch); // fsync must succeed before COMMIT is sent
                        if (closed.get() || Thread.currentThread().isInterrupted())
                            throw new IOException("activation cancelled before actor COMMIT");
                        if (ticket == null) {
                            // Explicit legacy host-only double, no runtime ticket.
                            writePair("COMMIT", disk.authority());
                        } else {
                            boolean enqueued = ticket.enqueueCommit(
                                    () -> commitPublisher.execute(() -> {
                                try {
                                    // Enqueue-time authority is insufficient:
                                    // recheck on the physical executor thread.
                                    boolean dispatched = ticket.dispatchIfCurrent(() -> {
                                        if (closed.get()) return;
                                        try {
                                            writePair("COMMIT", disk.authority());
                                        } catch (IOException failure) {
                                            throw new java.io.UncheckedIOException(failure);
                                        }
                                    });
                                    if (!dispatched) close(); // stale: never write actor ingress
                                } catch (RuntimeException failure) {
                                    close(); // ambiguous command path is fail closed
                                }
                            }));
                            if (!enqueued)
                                throw new IOException("stale supervisor fsync completion denied");
                        }
                        if (!"APPENDED".equals(line()) || closed.get())
                            throw new IOException("Atto actor did not commit after durable fsync");
                    } finally {
                        // Must release physical I/O even on timeout/failure,
                        // after disk and actor COMMIT receipt processing.
                        if (ticket != null) ticket.close();
                    }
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
                int count = (int) Math.min(128L, highWatermark - from);
                if (count == 0 || maxBytes == 0) return List.of();
                return disk.readRange(from, count, Math.min(MAX_RANGE_BYTES, maxBytes));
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
            commitPublisher.shutdownNow();
            process.destroyForcibly();
            // The physical guest must be gone before retiring this host
            // supervisor adapter or reusing the partition's storage lease.
            try {
                if (!process.waitFor(5, TimeUnit.SECONDS))
                    throw new IllegalStateException("Atto guest did not physically quiesce");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while draining Atto guest", interrupted);
            } finally {
                try { in.close(); } catch (IOException ignored) { }
                try { out.close(); } catch (IOException ignored) { }
                try {
                    if (disk != null) disk.close();
                } finally {
                    if (supervisorHooks != null) supervisorHooks.close();
                }
            }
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
            for (int n = 0; n < MAX_REQUESTS_PER_CONNECTION; n++) {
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

    private static Disk startDisk(String binary, String directory,
                                  SupervisorHooks hooks) throws IOException {
        Disk disk = new Disk(binary, directory, hooks != null);
        try {
            if (hooks != null) hooks.bind(disk);
            return disk;
        } catch (RuntimeException | IOException error) {
            disk.close();
            throw error;
        }
    }

    public static void main(String[] args) throws Exception {
        // A normal durable launch must use KafkaRuntimeSupervisorMain.
        // Preserve the legacy bridge only when deliberately invoking the
        // clearly marked test-double mode, never as a production fallback.
        if (args.length > 1 && "--durable".equals(args[1]))
            throw new SecurityException("durable Kafka requires runtime-supervisor launcher");
        if (args.length > 1 && "--durable-host-only-test-double".equals(args[1])) {
            args = args.clone();
            args[1] = "--durable";
        }
        run(args, null);
    }

    /** Invoked by the compiler-backed runtime supervisor launcher. */
    static void run(String[] args, SupervisorHooks supervisorHooks) throws Exception {
        if (supervisorHooks != null && (args.length < 4 || !"--durable".equals(args[1])))
            throw new IllegalArgumentException("runtime supervisor requires durable mode");
        if (args.length < 4 || !args[0].matches("[0-9]{1,5}"))
            throw new IllegalArgumentException("usage: PORT -- <guest...> or PORT --durable DIR RUST_BIN -- <guest...>");
        int port = Integer.parseInt(args[0]);
        if (port < 1 || port > 65535) throw new IllegalArgumentException("invalid port");
        boolean durable = "--durable".equals(args[1]);
        if ((durable && (args.length < 7 || !"--".equals(args[4])))
                || (!durable && !"--".equals(args[1])))
            throw new IllegalArgumentException("invalid bridge mode");
        List<String> command = Arrays.asList(args).subList(durable ? 5 : 2, args.length);
        try (Disk disk = durable ? startDisk(args[3], args[2], supervisorHooks) : null;
             Guest guest = new Guest(command, disk, supervisorHooks);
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
