import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Independent Java Kafka-wire reference: one volatile, bounded partition,
 * no Atto guest process, no WAL, transactions, consumer group, or replication.
 * Explicit API/version support only. This is NOT upstream Kafka compatibility.
 */
public final class KafkaJavaReferenceServer implements AutoCloseable {
    private static final String TOPIC = "events";
    private static final int PARTITION = 0;
    private static final int NODE = 1;
    private static final int MAX_CLIENTS = 16;
    private final KafkaPartitionReference partition = new KafkaPartitionReference();
    private final ServerSocket listener;
    private final Semaphore clients = new Semaphore(MAX_CLIENTS);
    private final ThreadPoolExecutor workers = new ThreadPoolExecutor(
            MAX_CLIENTS, MAX_CLIENTS, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(MAX_CLIENTS),
            new ThreadPoolExecutor.AbortPolicy());
    private final Thread acceptor;
    private final Object admission = new Object();
    private final java.util.Set<Socket> active = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private boolean stopping; // guarded by admission

    private KafkaJavaReferenceServer(ServerSocket listener) {
        this.listener = listener;
        acceptor = new Thread(this::acceptClients, "kafka-java-reference-accept");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    public static KafkaJavaReferenceServer start(int port) throws IOException {
        if (port < 0 || port > 65535) throw new IllegalArgumentException("bad port");
        ServerSocket server = new ServerSocket();
        server.setReuseAddress(false);
        try {
            server.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), port),
                    MAX_CLIENTS);
            return new KafkaJavaReferenceServer(server);
        } catch (IOException | RuntimeException failed) {
            server.close();
            throw failed;
        }
    }

    public int localPort() { return listener.getLocalPort(); }

    private static boolean is(KafkaWire.Request r, int key, int version) {
        return r.apiKey() == key && r.apiVersion() == version;
    }

    /** A version response advertising ONLY the API/version subset we implement. */
    private static byte[] versions(KafkaWire.Request request) throws KafkaWire.Malformed {
        KafkaRequests.apiVersions(request);
        int[][] apis = {{0, 3, 3}, {1, 4, 4}, {2, 1, 1}, {3, 0, 0}, {18, 0, 3}};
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

    byte[] handle(KafkaWire.Request request) throws KafkaWire.Malformed {
        if (request.apiKey() == 18) return versions(request);
        if (is(request, 3, 0)) {
            KafkaRequests.Metadata query = KafkaRequests.metadataV0(request.body());
            if (!query.allTopics() && !query.topics().isEmpty()
                    && (query.topics().size() != 1 || !TOPIC.equals(query.topics().get(0))))
                throw new KafkaWire.Malformed("unknown topic");
            return KafkaWire.responseFrame(request, KafkaResponses.metadataV0(
                    TOPIC, PARTITION, "127.0.0.1", localPort(), NODE));
        }
        if (is(request, 0, 3)) {
            KafkaRequests.Produce produce = KafkaRequests.produceV3(request.body());
            if (produce.transactionalId() != null || produce.acks() == -1)
                throw new KafkaWire.Malformed("transactions and ISR acknowledgements unsupported");
            if (produce.partitions().size() != 1)
                throw new KafkaWire.Malformed("one partition only");
            KafkaRequests.ProducedPartition incoming = produce.partitions().get(0);
            if (!TOPIC.equals(incoming.topic()) || incoming.partition() != PARTITION)
                throw new KafkaWire.Malformed("unknown topic/partition");
            long offset = partition.append(incoming.recordBatches());
            if (produce.acks() == 0) return null;
            return KafkaWire.responseFrame(request, KafkaResponses.produceV3(
                    TOPIC, PARTITION, (short) 0, offset, -1));
        }
        if (is(request, 1, 4)) {
            KafkaRequests.Fetch fetch = KafkaRequests.fetchV4(request.body());
            if (fetch.replicaId() != -1 || fetch.isolationLevel() != 0 || fetch.partitions().size() != 1)
                throw new KafkaWire.Malformed("only consumer fetch supported");
            KafkaRequests.FetchedPartition wanted = fetch.partitions().get(0);
            if (!TOPIC.equals(wanted.topic()) || wanted.partition() != PARTITION)
                throw new KafkaWire.Malformed("unknown topic/partition");
            int budget = Math.min(KafkaWire.MAX_FRAME - 1024,
                    Math.min(fetch.maxBytes(), wanted.maxBytes()));
            KafkaPartitionReference.Snapshot snapshot = partition.snapshot(wanted.offset(), budget);
            if (wanted.offset() > snapshot.highWatermark())
                throw new KafkaWire.Malformed("fetch offset out of range");
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            for (byte[] batch : snapshot.batches()) bytes.writeBytes(batch);
            byte[] batches = bytes.size() == 0 ? null : bytes.toByteArray();
            return KafkaWire.responseFrame(request, KafkaResponses.fetchV4(
                    TOPIC, PARTITION, (short) 0, snapshot.highWatermark(),
                    snapshot.highWatermark(), List.of(), batches));
        }
        if (is(request, 2, 1)) {
            KafkaRequests.ListOffsets queries = KafkaRequests.listOffsetsV1(request.body());
            if (queries.partitions().size() != 1)
                throw new KafkaWire.Malformed("one partition only");
            KafkaRequests.OffsetQuery wanted = queries.partitions().get(0);
            if (!TOPIC.equals(wanted.topic()) || wanted.partition() != PARTITION)
                throw new KafkaWire.Malformed("unknown topic/partition");
            long offset = switch ((int) wanted.timestamp()) {
                case -1 -> partition.highWatermark();
                case -2 -> 0;
                default -> throw new KafkaWire.Malformed("unsupported timestamp lookup");
            };
            // Validate timestamp before casting to int: no other values supported.
            if (wanted.timestamp() != -1L && wanted.timestamp() != -2L)
                throw new KafkaWire.Malformed("unsupported timestamp lookup");
            return KafkaWire.responseFrame(request, KafkaResponses.listOffsetsV1(
                    TOPIC, PARTITION, (short) 0, -1, offset));
        }
        throw new KafkaWire.Malformed("unsupported Kafka API/version");
    }

    private void serveClient(Socket accepted) {
        try (Socket client = accepted) {
            client.setSoTimeout(5_000);
            client.setTcpNoDelay(true);
            for (int i = 0; i < 10_000; i++) {
                byte[] packet = KafkaWire.readFrame(client.getInputStream());
                if (packet == null) return;
                // Strict parse failures terminate the connection without a fake success.
                byte[] response = handle(KafkaWire.decodeRequest(packet));
                if (response != null) client.getOutputStream().write(response);
            }
        } catch (IOException ignored) {
            // Closed/malformed/slow client. Never leak a permit.
        } finally {
            active.remove(accepted);
            clients.release();
        }
    }

    private void acceptClients() {
        while (!listener.isClosed()) {
            try {
                Socket incoming = listener.accept();
                synchronized (admission) {
                    if (stopping || !clients.tryAcquire()) {
                        incoming.close();
                        continue;
                    }
                    active.add(incoming);
                    try {
                        workers.execute(() -> serveClient(incoming));
                    } catch (RuntimeException rejected) {
                        active.remove(incoming);
                        clients.release();
                        incoming.close();
                    }
                }
            } catch (SocketException stopped) {
                if (!listener.isClosed()) System.err.println("Kafka reference listener fault");
                return;
            } catch (IOException error) {
                if (!listener.isClosed()) System.err.println("Kafka reference accept failed");
            }
        }
    }

    @Override public void close() throws IOException {
        IOException failure = null;
        synchronized (admission) {
            stopping = true;
            try { listener.close(); } catch (IOException ex) { failure = ex; }
            // Thread interruption alone does not unblock classic Socket reads.
            // Close all admitted sockets, including workers not yet started.
            for (Socket socket : active) {
                try { socket.close(); }
                catch (IOException ex) {
                    if (failure == null) failure = ex; else failure.addSuppressed(ex);
                }
            }
            workers.shutdownNow();
        }
        try {
            acceptor.join(5_000);
            if (acceptor.isAlive() || !workers.awaitTermination(5, TimeUnit.SECONDS))
                throw new IOException("Kafka reference shutdown did not quiesce");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            IOException ex = new IOException("Kafka reference shutdown interrupted", interrupted);
            if (failure == null) failure = ex; else failure.addSuppressed(ex);
        } catch (IOException ex) {
            if (failure == null) failure = ex; else failure.addSuppressed(ex);
        }
        if (failure != null) throw failure;
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1 || !args[0].matches("[0-9]{1,5}"))
            throw new IllegalArgumentException("usage: KafkaJavaReferenceServer <port>");
        int port = Integer.parseInt(args[0]);
        if (port == 0) throw new IllegalArgumentException("CLI requires nonzero port");
        try (KafkaJavaReferenceServer server = start(port)) {
            System.out.println("KAFKA_JAVA_VOLATILE_REFERENCE=127.0.0.1:" + server.localPort()
                    + " ATTO_GUEST=NOT_EXECUTED");
            new java.util.concurrent.CountDownLatch(1).await();
        }
    }
}
