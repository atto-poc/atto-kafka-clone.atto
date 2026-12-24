import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * Equal-workload benchmark client, NOT proof of Atto native performance
 * unless its endpoint is a pinned compiler-backed Atto actor.
 *
 * One record per Produce request, acks=1, disabled idempotence, no compression,
 * fresh empty durable directory, strict fsync-before-ack when durable mode.
 * Prints separate produce and end-to-end timing plus p50/p95/p99 ACK latency.
 */
public final class KafkaOfficialClientPerf {
    private KafkaOfficialClientPerf() { }
    private static byte[] value(int i) {
        byte[] b = new byte[128];
        for (int x = 0; x < b.length; x++) b[x] = (byte)(x * 19 + i * 31);
        return b;
    }
    private static Properties producer(String bootstrap) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "atto-kafka-perf-producer");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
        p.put(ProducerConfig.ACKS_CONFIG, "1");
        p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "1");
        p.put(ProducerConfig.RETRIES_CONFIG, "0");
        p.put(ProducerConfig.LINGER_MS_CONFIG, "0");
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "none");
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "12000");
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "30000");
        return p;
    }
    private static Properties consumer(String bootstrap) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, "atto-kafka-perf-consumer");
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "atto-kafka-perf-manual-assignment");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "256");
        p.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "1048576");
        p.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "131072");
        p.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "12000");
        p.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "30000");
        return p;
    }
    private static double millis(long nanos) { return nanos / 1_000_000.0; }
    private static double rate(long count, long nanos) { return count * 1_000_000_000.0 / nanos; }
    private static double percentile(List<Long> ns, double p) {
        int ix = Math.max(0, (int)Math.ceil(p * ns.size()) - 1);
        return millis(ns.get(ix));
    }
    public static void main(String[] args) throws Exception {
        if (args.length != 3) throw new IllegalArgumentException(
                "usage: KafkaOfficialClientPerf PORT COUNT JAVA_GUEST_DOUBLE|ATTO_REAL_GUEST");
        int port = Integer.parseInt(args[0]);
        int count = Integer.parseInt(args[1]);
        String backend = args[2];
        if (port < 1 || port > 65535 || count < 1 || count > 100_000
                || !(backend.equals("JAVA_GUEST_DOUBLE") || backend.equals("ATTO_REAL_GUEST")))
            throw new IllegalArgumentException("invalid benchmark parameters");
        String bootstrap = "127.0.0.1:" + port;
        List<Long> ackNs = new ArrayList<>(count);
        long produceStart, produceEnd;
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(producer(bootstrap))) {
            if (producer.partitionsFor("events").size() != 1)
                throw new AssertionError("unexpected partitions");
            produceStart = System.nanoTime();
            for (int i = 0; i < count; i++) {
                byte[] key = new byte[]{(byte)i, (byte)(i >>> 8), 0, (byte)0xff};
                long before = System.nanoTime();
                RecordMetadata ack = producer.send(new ProducerRecord<>(
                        "events", 0, key, value(i))).get(20, TimeUnit.SECONDS);
                long after = System.nanoTime();
                if (ack.offset() != i || ack.partition() != 0)
                    throw new AssertionError("offset discontinuity: " + i);
                ackNs.add(after - before);
            }
            produceEnd = System.nanoTime();
        }
        long received = 0;
        TopicPartition tp = new TopicPartition("events", 0);
        long endToEndEnd;
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumer(bootstrap))) {
            consumer.assign(List.of(tp));
            consumer.seek(tp, 0L);
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(10);
            while (received < count && System.nanoTime() < deadline) {
                for (ConsumerRecord<byte[], byte[]> record :
                        consumer.poll(Duration.ofMillis(250)).records(tp)) {
                    if (record.offset() != received
                            || !Arrays.equals(record.value(), value((int)received)))
                        throw new AssertionError("fetch data/offset mismatch at " + received);
                    received++;
                }
            }
            endToEndEnd = System.nanoTime();
        }
        if (received != count) throw new AssertionError("incomplete benchmark fetch");
        Collections.sort(ackNs);
        System.out.printf(java.util.Locale.ROOT,
                "KAFKA_PERF_JSON={\"backend\":\"%s\",\"records\":%d,"
                + "\"payload_bytes\":128,\"produce_rps\":%.2f,\"end_to_end_rps\":%.2f,"
                + "\"ack_p50_ms\":%.3f,\"ack_p95_ms\":%.3f,\"ack_p99_ms\":%.3f,"
                + "\"fsync_policy\":\"every_append\",\"acks\":1,"
                + "\"protocol\":\"Kafka_3_9_1\",\"batching\":\"one_record_per_request\"}%n",
                backend, count, rate(count, produceEnd-produceStart),
                rate(count, endToEndEnd-produceStart), percentile(ackNs,.50),
                percentile(ackNs,.95), percentile(ackNs,.99));
        System.out.println("KAFKA_PERF_CORRECTNESS=PASS consumed=" + received);
    }
}
