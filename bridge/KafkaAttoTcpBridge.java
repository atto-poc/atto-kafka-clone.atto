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
import java.nio.file.Path;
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
 * EXPERIMENTAL: loopback-only Kafka v0-v4
 * binary TCP adapter. The child Atto actor exclusively owns records/offsets.
 * The host decodes requests, rewrites Kafka batch base-offset fields (not CRC),
 * and returns responses using actor-issued offsets. There is NO Java log map.
 *
 * Requires a real compiled/working `guest/kafka_partition_stdio.atto` process.
 * Fail closed rather than ever treating the host as a durable Kafka broker.
 */
public final class KafkaAttoTcpBridge {
    private static final int MAX_CLIENTS = 16;
    private static final int MAX_GUEST_BATCH = 64 * 1024;
    private static final int MAX_LOG_BYTES = 256 * 1024 * 1024;
    private static final int MAX_RECORDS = PartitionDiskLog.MAX_RECORDS;
    private static final int FETCH_WINDOW_RECORDS = 64;
    private static final int FETCH_WINDOW_BYTES = 256 * 1024;
    private static final int SEEK_BITS = 17; // 100000 records <= 2^17
    private static final long IPC_TIMEOUT_MS = 10_000;
    private static final HexFormat HEX = HexFormat.of();
    private static final String TOPIC = "events";
    private static final int PARTITION = 0;
    private static final int NODE = 1;

    private KafkaAttoTcpBridge() { }

    // Package-private solely for the executable fault-injection harness.
    // Public TCP entrypoint always constructs Guest with NO fault hook.
    static final class Guest implements AutoCloseable {
        private final Process process;
        private final BufferedReader in;
        private final BufferedWriter out;
        private final ExecutorService ordered;
        // Dedicated bounded single-writer filesystem task lane. Ordered IPC may
        // await this future but never performs a physical fsync itself.
        private final ThreadPoolExecutor diskIo;
        private final AtomicBoolean closed = new AtomicBoolean();
        private PartitionDiskLog disk;
        private long admittedBytes = 0;
        private long expectedNextOffset = 0; // validation witness only; Atto actor allocates offsets

        Guest(List<String> command, Path durableDir) throws Exception {
            this(command, durableDir, point -> { });
        }

        Guest(List<String> command, Path durableDir, PartitionDiskLog.FailureHook hook)
                throws Exception {
            if (command == null || command.isEmpty()) throw new IOException("missing Atto guest command");
            process = new ProcessBuilder(command).start();
            in = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.US_ASCII));
            out = new BufferedWriter(new OutputStreamWriter(process.getOutputStream(), StandardCharsets.US_ASCII));
            ordered = java.util.concurrent.Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "atto-kafka-ipc");
                t.setDaemon(true);
                return t;
            });
            diskIo = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
                    new ArrayBlockingQueue<>(1), r -> {
                Thread t = new Thread(r, "atto-kafka-disk-io");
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
                String ready = execute(() -> line(), 20_000);
                if (!"READY".equals(ready) || !process.isAlive())
                    throw new IOException("Atto actor guest failed startup");
                if (durableDir != null) {
                    disk = PartitionDiskLog.open(durableDir,
                            PartitionDiskLog.DEFAULT_SEGMENT_BYTES, hook);
                    // Fail if actor cannot disable bypass of the fsync barrier.
                    // Mode pin precedes any recovery or Produce.
                    execute(() -> {
                        write("MODE_DURABLE");
                        if (!"OK".equals(line()))
                            throw new IOException("Atto actor rejected durability mode");
                        disk.replay((offset, batch) -> {
                            write("RECOVER");
                            write(HEX.formatHex(batch));
                            String actorOffset = line();
                            String acknowledgement = line();
                            if (!Long.toString(offset).equals(actorOffset)
                                    || !"RECOVERED".equals(acknowledgement)
                                    || offset != expectedNextOffset)
                                throw new IOException("Atto recovery offset/epoch mismatch");
                            if (admittedBytes > MAX_LOG_BYTES - batch.length)
                                throw new IOException("replay quota exceeded");
                            expectedNextOffset++;
                            admittedBytes += batch.length;
                        });
                        return null;
                    }, 600_000);
                }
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
                if (admittedBytes > MAX_LOG_BYTES - batch.length || expectedNextOffset >= MAX_RECORDS)
                    throw new IOException("Atto append quota exceeded");
                write(disk == null ? "APPEND" : "PREPARE");
                write(HEX.formatHex(batch));
                String offsetLine = line(); // printed by Atto actor, not by Java
                String ack = line();
                String expectedAck = disk == null ? "APPENDED" : "PREPARED";
                if (!expectedAck.equals(ack) || !offsetLine.matches("(0|[1-9][0-9]{0,17})"))
                    throw new IOException("invalid Atto append reservation/ACK");
                long offset;
                try { offset = Long.parseLong(offsetLine); }
                catch (NumberFormatException invalid) { throw new IOException("bad Atto offset", invalid); }
                if (offset != expectedNextOffset)
                    throw new IOException("Atto actor offset discontinuity: fail closed");
                if (disk != null) {
                    // After actor has acknowledged PREPARE but before any disk
                    // side effect, a crash may discard the staged (uncommitted)
                    // actor batch and must not create an ACK.
                    disk.testFault(PartitionDiskLog.FaultPoint.AFTER_PREPARE);
                    // Disk I/O occurs AFTER actor PREPARE returns, never within an
                    // actor critical method. Only COMMIT makes it fetch-visible.
                    // Actual blocking append + fsync runs on the dedicated
                    // filesystem task, NOT on IPC, actor, or TCP client threads.
                    // The actor cannot COMMIT until the task completes.
                    Future<?> flushed = diskIo.submit(() -> {
                        disk.append(offset, batch);
                        return null;
                    });
                    try {
                        flushed.get(IPC_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IOException("disk fsync interrupted, no ACK", interrupted);
                    } catch (ExecutionException | TimeoutException failed) {
                        throw new IOException("disk fsync failed/expired, no ACK", failed);
                    }
                    // On success the disk task completed physical force(true).
                    // An injected failure now must be replayed on next startup,
                    // even if the client never received an ACK.
                    disk.testFault(PartitionDiskLog.FaultPoint.BEFORE_COMMIT);
                    write("COMMIT");
                    if (!"APPENDED".equals(line()))
                        throw new IOException("Atto actor did not commit durable record");
                    disk.testFault(PartitionDiskLog.FaultPoint.AFTER_COMMIT);
                }
                expectedNextOffset++; // verifier only; no host offset allocation
                admittedBytes += batch.length; // host quota meter only, NOT offset authority
                return offset;
            }, IPC_TIMEOUT_MS);
        }

        // A window never carries the entire log across IPC; only the actor
        // selects the cursor and returns individual immutable batch payloads.
        record Window(long highWatermark, List<byte[]> batches, boolean outOfRange) { }

        private long readHighWatermark() throws IOException {
            write("HIGH_WATERMARK");
            String offset = line();
            String ack = line();
            if (!"OFFSET".equals(ack) || !offset.matches("(0|[1-9][0-9]{0,17})"))
                throw new IOException("invalid actor watermark response");
            long next;
            try { next = Long.parseLong(offset); }
            catch (NumberFormatException malformed) {
                throw new IOException("invalid actor watermark", malformed);
            }
            if (next != expectedNextOffset)
                throw new IOException("actor watermark and disk witness differ");
            return next;
        }

        long highWatermark() throws IOException {
            return execute(() -> readHighWatermark(), IPC_TIMEOUT_MS);
        }

        private void seekActor(long startOffset) throws IOException {
            if (startOffset < 0 || startOffset > MAX_RECORDS)
                throw new IOException("seek exceeds bounded actor offsets");
            write("SEEK_BEGIN");
            if (!"OK".equals(line())) throw new IOException("actor rejected seek start");
            for (int shift = SEEK_BITS - 1; shift >= 0; shift--) {
                write((startOffset & (1L << shift)) == 0 ? "S0" : "S1");
                if (!"OK".equals(line())) throw new IOException("actor rejected seek bit");
            }
            write("SEEK_END");
            if (!"OK".equals(line())) throw new IOException("actor rejected seek offset");
        }

        Window fetchWindow(long startOffset, int maxBytes) throws IOException {
            if (maxBytes <= 0 || maxBytes > FETCH_WINDOW_BYTES)
                throw new IOException("fetch window size out of bounds");
            return execute(() -> {
                long high = readHighWatermark();
                // Client offset errors must disconnect ONLY that client;
                // never poison the globally shared guest/IPC executor.
                if (startOffset < 0 || startOffset > high)
                    return new Window(high, List.of(), true);
                seekActor(startOffset); // actor-owned cursor, not host index/map
                ArrayList<byte[]> records = new ArrayList<>();
                int used = 0;
                while (records.size() < FETCH_WINDOW_RECORDS
                        && startOffset + records.size() < high) {
                    write("NEXT");
                    String reply = line();
                    if ("END".equals(reply) || "ERR".equals(reply))
                        throw new IOException("actor prematurely ended bounded fetch");
                    if ((reply.length() & 1) != 0 || reply.length() > MAX_GUEST_BATCH * 2)
                        throw new IOException("invalid actor batch encoding");
                    byte[] record;
                    try { record = HEX.parseHex(reply); }
                    catch (IllegalArgumentException malformed) {
                        throw new IOException("invalid actor batch hex", malformed);
                    }
                    if (record.length < 61 || record.length > MAX_GUEST_BATCH)
                        throw new IOException("invalid actor batch length");
                    try {
                        List<KafkaWire.Batch> parsed = KafkaWire.parseBatches(record);
                        if (parsed.size() != 1 || parsed.get(0).recordCount() != 1
                                || parsed.get(0).lastOffsetDelta() != 0)
                            throw new IOException("invalid actor batch layout");
                    } catch (KafkaWire.Malformed malformed) {
                        throw new IOException("corrupt actor record", malformed);
                    }
                    // A too-large first batch results in an empty fetch, not
                    // an unbounded response or incorrect offset advancement.
                    if (record.length > maxBytes - used) break;
                    ByteBuffer.wrap(record).order(ByteOrder.BIG_ENDIAN)
                            .putLong(0, startOffset + records.size());
                    records.add(record);
                    used += record.length;
                }
                return new Window(high, List.copyOf(records), false);
            }, IPC_TIMEOUT_MS);
        }

        @Override public void close() {
            if (!closed.compareAndSet(false, true)) return;
            ordered.shutdownNow();
            process.destroyForcibly();
            try { in.close(); } catch (IOException ignored) { }
            try { out.close(); } catch (IOException ignored) { }
            // Do not release disk lease while an interrupted/slow force(true)
            // is physically in flight. Let process exit retain the lock if
            // this task cannot be quiesced.
            diskIo.shutdown();
            boolean quiesced = false;
            try { quiesced = diskIo.awaitTermination(30, TimeUnit.SECONDS); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            if (quiesced) {
                try { if (disk != null) disk.close(); } catch (IOException ignored) { }
            } else {
                System.err.println("ATTO_KAFKA_DISK_TASK_NOT_QUIESCED=YES (retain lease)");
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
            // The actor returns only a bounded contiguous range; no Java
            // offset ownership, full-log snapshot or O(total log size) scan.
            int requested = Math.min(FETCH_WINDOW_BYTES,
                    Math.min(p.maxBytes(), fetch.maxBytes()));
            if (requested <= 0) throw new KafkaWire.Malformed("invalid fetch byte cap");
            Guest.Window window = guest.fetchWindow(p.offset(), requested);
            if (window.outOfRange())
                throw new KafkaWire.Malformed("fetch offset out of range");
            long highWatermark = window.highWatermark();
            ByteArrayOutputStream batches = new ByteArrayOutputStream();
            for (byte[] record : window.batches()) {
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
            long next = guest.highWatermark();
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
            // A 10k-record producer may reuse one connection for 10k requests
            // plus metadata; keep a finite but sufficiently large frame cap.
            for (int n = 0; n < 200_000; n++) {
                byte[] frame = KafkaWire.readFrame(client.getInputStream());
                if (frame == null) return;
                byte[] response = handle(KafkaWire.decodeRequest(frame), guest, port);
                if (response != null) {
                    client.getOutputStream().write(response);
                    client.getOutputStream().flush();
                }
            }
        } catch (IOException rejected) {
            System.err.println("Kafka client disconnected: " + rejected.getClass().getSimpleName()
                    + " reason=" + String.valueOf(rejected.getMessage()));
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 4 || !args[0].matches("[0-9]{1,5}"))
            throw new IllegalArgumentException("usage: KafkaAttoTcpBridge PORT [--durable-dir PATH] -- <guest-command...>");
        int port = Integer.parseInt(args[0]);
        if (port < 1 || port > 65535) throw new IllegalArgumentException("invalid port");
        Path durableDir = null;
        int separator = 1;
        if ("--durable-dir".equals(args[1])) {
            if (args.length < 6) throw new IllegalArgumentException("durable directory missing");
            durableDir = Path.of(args[2]);
            separator = 3;
        }
        if (!"--".equals(args[separator]) || separator + 1 >= args.length)
            throw new IllegalArgumentException("missing guest command separator");
        List<String> command = Arrays.asList(args).subList(separator + 1, args.length);
        try (Guest guest = new Guest(command, durableDir);
             ServerSocket listener = new ServerSocket()) {
            listener.setReuseAddress(false);
            listener.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), port), MAX_CLIENTS);
            Semaphore clients = new Semaphore(MAX_CLIENTS);
            ThreadPoolExecutor pool = new ThreadPoolExecutor(MAX_CLIENTS, MAX_CLIENTS,
                    0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(MAX_CLIENTS),
                    new ThreadPoolExecutor.AbortPolicy());
            System.err.println(durableDir == null
                    ? "ATTO_KAFKA_EXPERIMENTAL_EPHEMERAL=127.0.0.1:" + port
                    : "ATTO_KAFKA_EXPERIMENTAL_DURABLE=127.0.0.1:" + port);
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
