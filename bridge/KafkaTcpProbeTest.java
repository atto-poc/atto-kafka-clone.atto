import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

/** Real loopback socket test for the HOST_ONLY ApiVersions probe, NOT an Atto broker. */
public final class KafkaTcpProbeTest {
    private KafkaTcpProbeTest() { }

    private static byte[] apiVersions(int version, int corr) {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        KafkaWire.putI16(b, 18);
        KafkaWire.putI16(b, version);
        KafkaWire.putI32(b, corr);
        byte[] client = "socket".getBytes(StandardCharsets.UTF_8);
        KafkaWire.putI16(b, client.length);
        b.writeBytes(client);
        if (version >= 3) {
            KafkaWire.putUnsigned(b, 0); // request header tagged fields
            KafkaWire.putCompactString(b, "probe-test");
            KafkaWire.putCompactString(b, "1.0");
            KafkaWire.putUnsigned(b, 0); // request body tagged fields
        }
        return b.toByteArray();
    }

    private static void require(boolean value, String name) {
        if (!value) throw new AssertionError(name);
    }

    public static void main(String[] args) throws Exception {
        int port;
        try (ServerSocket reservation = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            port = reservation.getLocalPort();
        }
        Thread thread = new Thread(() -> {
            try { KafkaProtocolProbe.serve(port); }
            catch (Exception ex) { throw new IllegalStateException("probe failure", ex); }
        }, "host-only-probe");
        thread.setDaemon(true);
        thread.start();
        Socket client = null;
        for (int i = 0; i < 40; i++) {
            try {
                client = new Socket("127.0.0.1", port);
                break;
            } catch (java.net.ConnectException temporary) {
                Thread.sleep(25);
            }
        }
        if (client == null) throw new AssertionError("probe did not start");
        try (Socket socket = client) {
            socket.setSoTimeout(2500);
            for (int v : new int[]{0, 3, 4}) {
                socket.getOutputStream().write(KafkaWire.requestFrame(apiVersions(v, 71 + v)));
                socket.getOutputStream().flush();
                byte[] response = KafkaWire.readFrame(socket.getInputStream());
                require(response != null && response.length >= 12, "framed ApiVersions response");
                ByteBuffer parsed = ByteBuffer.wrap(response).order(ByteOrder.BIG_ENDIAN);
                require(parsed.getInt(0) == 71 + v, "correlation ID");
                require(parsed.getShort(4) == 0, "error code");
                if (v == 0) require(parsed.getInt(6) == 1, "one advertised API");
                else require((response[6] & 0xff) == 2, "compact one-element API array");
            }
        }
        System.out.println("HOST_ONLY_KAFKA_TCP_APIVERSIONS_PASS versions=0,3,4 ATTO_GUEST=NOT_EXECUTED");
    }
}
