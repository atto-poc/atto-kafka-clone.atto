import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;

/**
 * Loopback-only HOST-ONLY ApiVersions protocol probe.
 * Does not claim to be an Atto Kafka broker, does not store or acknowledge records.
 * All APIs except ApiVersions close the connection fail-closed.
 */
public final class KafkaProtocolProbe {
    private KafkaProtocolProbe() { }

    public static byte[] respond(byte[] requestPayload) throws IOException {
        KafkaWire.Request request = KafkaWire.decodeRequest(requestPayload);
        KafkaRequests.apiVersions(request);
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        KafkaWire.putI16(body, 0); // error code NONE
        if (request.apiVersion() < 3) {
            KafkaWire.putI32(body, 1); // one supported API
            KafkaWire.putI16(body, 18); // ApiVersions
            KafkaWire.putI16(body, 0);
            KafkaWire.putI16(body, 3);
            if (request.apiVersion() >= 1) KafkaWire.putI32(body, 0); // throttle time
        } else {
            KafkaWire.putUnsigned(body, 2); // compact ARRAY length 1 + 1
            KafkaWire.putI16(body, 18);
            KafkaWire.putI16(body, 0);
            KafkaWire.putI16(body, 3);
            KafkaWire.putUnsigned(body, 0); // tagged fields on API key
            KafkaWire.putI32(body, 0); // throttle time
            KafkaWire.putUnsigned(body, 0); // response body tagged fields
        }
        return KafkaWire.responseFrame(request, body.toByteArray());
    }

    /** Serve a small number of local clients for manual handshake verification. */
    public static void serve(int port) throws IOException {
        if (port <= 0 || port > 65535) throw new IllegalArgumentException("invalid port");
        InetAddress loopback = InetAddress.getByName("127.0.0.1");
        try (ServerSocket server = new ServerSocket()) {
            server.setReuseAddress(false);
            server.bind(new InetSocketAddress(loopback, port), 16);
            server.setSoTimeout(30_000);
            System.err.println("HOST_ONLY_KAFKA_APIVERSIONS_PROBE=127.0.0.1:" + port);
            while (true) {
                try (Socket client = server.accept()) {
                    client.setSoTimeout(5_000);
                    for (int requestCount = 0; requestCount < 32; requestCount++) {
                        byte[] frame = KafkaWire.readFrame(client.getInputStream());
                        if (frame == null) break;
                        try {
                            byte[] reply = respond(frame);
                            client.getOutputStream().write(reply);
                            client.getOutputStream().flush();
                        } catch (KafkaWire.Malformed malformed) {
                            // The probe cannot provide safe responses for unsupported APIs.
                            // NEVER acknowledge Produce/Fetch from this host-only process.
                            break;
                        }
                    }
                } catch (IOException clientFailure) {
                    System.err.println("probe client closed: " + clientFailure.getClass().getSimpleName());
                }
            }
        }
    }

    public static void main(String[] args) throws IOException {
        if (args.length != 1 || !args[0].matches("[0-9]{1,5}"))
            throw new IllegalArgumentException("usage: KafkaProtocolProbe <loopback-port>");
        serve(Integer.parseInt(args[0]));
    }
}
