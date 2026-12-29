import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * GENUINE OFFICIAL KAFKA JAVA CLIENTS against a supplied TCP endpoint.
 * Executing this class with the TEST DOUBLE is HOST_ONLY, NOT a real Atto guest.
 * Executing against the real Atto launch script and recording the exact
 * compiler/guest/CI identities is the separately required native guest gate.
 */
public final class KafkaOfficialClientContractTest {
    private KafkaOfficialClientContractTest() { }

    private static byte[] payload(int i) {
        byte[] bytes = new byte[48 + (i % 29)];
        for (int b = 0; b < bytes.length; b++) {
            bytes[b] = (byte) ((i * 71 + b * 17 + (b >>> 2)) & 255);
        }
        // Include NUL, high-bit values, and embedded CR/LF to catch text encoding.
        bytes[0] = 0;
        bytes[1] = (byte) 255;
        bytes[2] = '\r';
        bytes[3] = '\n';
        return bytes;
    }

    private static byte[] key(int i) {
        return new byte[]{0, (byte) i, (byte) 255, (byte)(i >>> 8)};
    }

    private static byte[] headerValue(int i) {
        return new byte[]{'h', 0, (byte) (i ^ 0xa5)};
    }

    private static Properties producerProperties(String bootstrap) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "atto-kafka-java-producer-contract");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
        p.put(ProducerConfig.ACKS_CONFIG, "1");
        p.put(ProducerConfig.RETRIES_CONFIG, "0");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "0");
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "none");
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, "16384");
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "12000");
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "6000");
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "12000");
        p.put(ProducerConfig.METADATA_MAX_AGE_CONFIG, "2000");
        p.put(ProducerConfig.RECONNECT_BACKOFF_MS_CONFIG, "50");
        return p;
    }

    private static Properties consumerProperties(String bootstrap) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, "atto-kafka-java-consumer-contract");
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "atto-kafka-client-contract-manual-assign");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "64");
        p.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, "1");
        p.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "250");
        // The experimental server hard-caps incoming Fetch maxBytes to 8 MiB.
        p.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "1048576");
        p.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "65536");
        p.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "9000");
        p.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "12000");
        p.put(ConsumerConfig.RECONNECT_BACKOFF_MS_CONFIG, "50");
        return p;
    }

    private static void require(boolean value, String description) {
        if (!value) throw new AssertionError(description);
    }

    public static void main(String[] args) throws Exception {
        String phase = "both";
        int startOffset = 0;
        int arg = 0;
        if (args.length == 4 && ("--produce-only".equals(args[0]) || "--consume-only".equals(args[0]))) {
            phase = args[0].substring(2, args[0].length() - 5);
            arg = 1;
        } else if (args.length == 5 && ("--produce-from".equals(args[0]) || "--consume-from".equals(args[0]))) {
            phase = args[0].substring(2, args[0].length() - 5);
            startOffset = Integer.parseInt(args[1]);
            arg = 2;
        } else if (args.length != 3) {
            throw new IllegalArgumentException("usage: [--produce-only|--consume-only|--produce-from N|--consume-from N] --port PORT COUNT");
        }
        if (!"--port".equals(args[arg])) throw new IllegalArgumentException("missing --port");
        int port = Integer.parseInt(args[arg + 1]);
        int count = Integer.parseInt(args[arg + 2]);
        if (port < 1 || port > 65535 || count < 1 || count > 10000
                || startOffset < 0 || startOffset + count > 100_000) {
            throw new IllegalArgumentException("invalid port/record count");
        }
        String bootstrap = "127.0.0.1:" + port;
        TopicPartition partition = new TopicPartition("events", 0);
        long sent = 0;
        if (!"consume".equals(phase)) try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(
                producerProperties(bootstrap))) {
            require(producer.partitionsFor("events").size() == 1, "metadata partitions");
            for (int i = startOffset; i < startOffset + count; i++) {
                ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(
                        "events", 0, null, key(i), payload(i));
                record.headers().add("binary", headerValue(i));
                RecordMetadata metadata;
                try {
                    metadata = producer.send(record).get(12, TimeUnit.SECONDS);
                } catch (Exception failure) {
                    throw new IllegalStateException(
                            "Kafka produce failed at expected offset " + i +
                            " of " + count + " starting " + startOffset, failure);
                }
                require(metadata.partition() == 0, "partition index mismatch");
                require(metadata.offset() == i, "non-contiguous actor offset " + i);
                sent++;
            }
        }

        long received = 0;
        if (!"produce".equals(phase)) try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(
                consumerProperties(bootstrap))) {
            consumer.assign(java.util.List.of(partition));
            consumer.seek(partition, startOffset);
            final long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(35);
            while (received < count && System.nanoTime() < end) {
                ConsumerRecords<byte[],byte[]> records = consumer.poll(Duration.ofMillis(300));
                for (ConsumerRecord<byte[],byte[]> record : records.records(partition)) {
                    int expectedOffset = startOffset + (int) received;
                    require(record.offset() == expectedOffset, "consumer offset mismatch");
                    require(Arrays.equals(record.value(), payload(expectedOffset)),
                            "binary payload mismatch at offset " + expectedOffset);
                    require(Arrays.equals(record.key(), key(expectedOffset)),
                            "binary key mismatch at offset " + expectedOffset);
                    var header = record.headers().lastHeader("binary");
                    require(header != null && Arrays.equals(header.value(),
                            headerValue(expectedOffset)),
                            "binary header mismatch at offset " + expectedOffset);
                    require(record.partition() == 0, "wrong consumer partition");
                    received++;
                }
            }
            require(received == count, "missing records after poll");
        }
        System.out.println("OFFICIAL_KAFKA_JAVA_CLIENT_CONTRACT=PASS sent=" + sent +
                " received=" + received + " topic=events partition=0 binary_key_value_headers=PASS" +
                " phase=" + phase + " start_offset=" + startOffset);
        System.out.println("CLIENT_TEST_PROVENANCE=EXTERNAL_ENDPOINT_ONLY; " +
                "Atto guest execution must be proven independently");
    }
}
