import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** Real Kafka client write/restart/verify harness. Run against TEST DOUBLE or Atto;
 * label execution according to the actual guest process, never this client alone. */
public final class KafkaOfficialClientRestartTest {
    private KafkaOfficialClientRestartTest() {}
    private static byte[] value(int i) {
        byte[] b = new byte[64 + (i % 9)];
        for (int j = 0; j < b.length; j++) b[j] = (byte)(i * 37 + j * 13);
        b[0] = 0; b[1] = (byte)255;
        return b;
    }
    private static byte[] key(int i) {
        return new byte[] {0, (byte) i, (byte)(i >>> 8), (byte)255};
    }
    private static byte[] header(int i) {
        return new byte[] {'h', 0, (byte)(i ^ 0x55)};
    }
    private static Properties producer(String address) {
        Properties p = new Properties();
        p.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, address);
        p.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
        p.setProperty(ProducerConfig.ACKS_CONFIG, "1");
        p.setProperty(ProducerConfig.RETRIES_CONFIG, "0");
        p.setProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG, "none");
        p.setProperty(ProducerConfig.LINGER_MS_CONFIG, "0");
        p.setProperty(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "9000");
        p.setProperty(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "20000");
        return p;
    }
    private static Properties consumer(String address) {
        Properties p = new Properties();
        p.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, address);
        p.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "atto-crash-recovery-manual-assignment");
        p.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.setProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "128");
        p.setProperty(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "1048576");
        p.setProperty(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "65536");
        p.setProperty(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "9000");
        p.setProperty(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "20000");
        return p;
    }
    public static void main(String[] args) throws Exception {
        if (args.length != 4) throw new IllegalArgumentException(
                "usage: KafkaOfficialClientRestartTest write|verify PORT START COUNT");
        String operation = args[0];
        int port = Integer.parseInt(args[1]);
        int start = Integer.parseInt(args[2]);
        int count = Integer.parseInt(args[3]);
        if (port < 1 || port > 65535 || start < 0 || count < 1 || start + (long)count > 100000)
            throw new IllegalArgumentException("invalid range");
        String address = "127.0.0.1:" + port;
        if (operation.equals("write")) {
            try (KafkaProducer<byte[], byte[]> p = new KafkaProducer<>(producer(address))) {
                for (int i = start; i < start + count; i++) {
                    ProducerRecord<byte[], byte[]> r = new ProducerRecord<>(
                            "events", 0, key(i), value(i));
                    r.headers().add("binary", header(i));
                    long actual = p.send(r).get(20, TimeUnit.SECONDS).offset();
                    if (actual != i) throw new AssertionError("ACK offset " + actual + " expected " + i);
                    if ((i - start + 1) % 16 == 0)
                        System.out.println("OFFICIAL_KAFKA_DURABLE_ACK_PROGRESS=" + (i - start + 1));
                }
            }
            System.out.println("OFFICIAL_KAFKA_RESTART_WRITE=PASS start=" + start + " count=" + count);
        } else if (operation.equals("verify")) {
            if (start != 0) throw new IllegalArgumentException("verification starts at offset zero");
            TopicPartition tp = new TopicPartition("events", 0);
            int received = 0;
            try (KafkaConsumer<byte[],byte[]> c = new KafkaConsumer<>(consumer(address))) {
                c.assign(List.of(tp));
                c.seek(tp, 0);
                long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(15);
                while (received < count && System.nanoTime() < deadline) {
                    for (ConsumerRecord<byte[],byte[]> r : c.poll(Duration.ofMillis(250)).records(tp)) {
                        if (r.offset() != received
                                || !Arrays.equals(r.key(), key(received))
                                || !Arrays.equals(r.value(), value(received))
                                || r.headers().lastHeader("binary") == null
                                || !Arrays.equals(r.headers().lastHeader("binary").value(),
                                        header(received)))
                            throw new AssertionError("corrupt/missing payload at " + received);
                        received++;
                    }
                }
            }
            if (received != count) throw new AssertionError("recovered " + received + "/" + count);
            System.out.println("OFFICIAL_KAFKA_RESTART_VERIFY=PASS records=" + received
                    + " binary_key_value_headers=PASS");
        } else {
            throw new IllegalArgumentException("unknown operation");
        }
    }
}
