import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Random;
import java.util.zip.CRC32C;

/** Host-only assertions. NO Atto compiler/guest or broker tests are executed here. */
public final class KafkaWireTest {
    private static int checks = 0;
    private KafkaWireTest() { }

    @FunctionalInterface interface Case { void run() throws Exception; }

    private static void ok(boolean condition, String description) {
        if (!condition) throw new AssertionError(description);
        checks++;
    }

    private static void bad(Case c, String description) throws Exception {
        try { c.run(); } catch (KafkaWire.Malformed expected) { checks++; return; }
        throw new AssertionError("expected malformed: " + description);
    }

    private static void eof(Case c, String description) throws Exception {
        try { c.run(); } catch (EOFException expected) { checks++; return; }
        throw new AssertionError("expected EOF: " + description);
    }

    private static void str(ByteArrayOutputStream out, String s) {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        KafkaWire.putI16(out, b.length);
        out.writeBytes(b);
    }

    private static byte[] request(int key, int version, int corr, byte[] body) {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        KafkaWire.putI16(b, key);
        KafkaWire.putI16(b, version);
        KafkaWire.putI32(b, corr);
        str(b, "client");
        if (KafkaWire.flexibleHeader(key, version)) KafkaWire.putUnsigned(b, 0);
        b.writeBytes(body);
        return b.toByteArray();
    }

    private static byte[] validBatch() {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        KafkaWire.putI64(b, 0); // base offset
        KafkaWire.putI32(b, 0); // replace length
        KafkaWire.putI32(b, 0); // leader epoch
        b.write(2);             // magic
        KafkaWire.putI32(b, 0); // replace crc
        KafkaWire.putI16(b, 0); // attributes
        KafkaWire.putI32(b, 0); // lastOffsetDelta
        KafkaWire.putI64(b, 1000); // firstTimestamp
        KafkaWire.putI64(b, 1000); // maxTimestamp
        KafkaWire.putI64(b, -1); // producer ID
        KafkaWire.putI16(b, -1); // producer epoch
        KafkaWire.putI32(b, -1); // base sequence
        KafkaWire.putI32(b, 1); // recordsCount
        // One Kafka record: length=7 (signed zig-zag varint 14), attrs=0,
        // timestampDelta=0, offsetDelta=0, keyLen=-1, valueLen=1,
        // value='A', headersCount=0.
        b.writeBytes(new byte[]{14, 0, 0, 0, 1, 2, 65, 0});
        byte[] bytes = b.toByteArray();
        ByteBuffer bb = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        bb.putInt(8, bytes.length - 12);
        CRC32C crc = new CRC32C();
        crc.update(bytes, 21, bytes.length - 21);
        bb.putInt(17, (int) crc.getValue());
        return bytes;
    }

    private static void recalcCrc(byte[] batch) {
        CRC32C crc = new CRC32C();
        crc.update(batch, 21, batch.length - 21);
        ByteBuffer.wrap(batch).order(ByteOrder.BIG_ENDIAN).putInt(17, (int) crc.getValue());
    }

    private static byte[] produceBody(byte[] batch) {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        KafkaWire.putI16(b, -1); // null transactional ID
        KafkaWire.putI16(b, 1); // acks=1
        KafkaWire.putI32(b, 1000);
        KafkaWire.putI32(b, 1); // topics
        str(b, "events");
        KafkaWire.putI32(b, 1); // partitions
        KafkaWire.putI32(b, 0);
        KafkaWire.putI32(b, batch.length);
        b.writeBytes(batch);
        return b.toByteArray();
    }

    private static byte[] fetchBody(int maxWait) {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        KafkaWire.putI32(b, -1); // consumer
        KafkaWire.putI32(b, maxWait);
        KafkaWire.putI32(b, 1);
        KafkaWire.putI32(b, 65536);
        b.write(0); // read_uncommitted
        KafkaWire.putI32(b, 1);
        str(b, "events");
        KafkaWire.putI32(b, 1);
        KafkaWire.putI32(b, 0);
        KafkaWire.putI64(b, 0);
        KafkaWire.putI32(b, 65536);
        return b.toByteArray();
    }

    public static void main(String[] args) throws Exception {
        byte[] legacy = request(18, 0, 0x12345678, new byte[0]);
        KafkaWire.Request decoded = KafkaWire.decodeRequest(legacy);
        ok(decoded.apiKey() == 18 && decoded.apiVersion() == 0, "legacy API/version");
        ok(decoded.correlationId() == 0x12345678, "correlation preserved");
        ok("client".equals(decoded.clientId()), "client ID decoded");
        ok(decoded.body().length == 0 && !decoded.flexible(), "legacy header v1");
        KafkaRequests.apiVersions(decoded);

        byte[] framed = KafkaWire.requestFrame(legacy);
        ok(Arrays.equals(legacy, KafkaWire.readFrame(new ByteArrayInputStream(framed))), "wire framing");
        ok(KafkaWire.readFrame(new ByteArrayInputStream(new byte[0])) == null, "clean EOF");
        eof(() -> KafkaWire.readFrame(new ByteArrayInputStream(new byte[]{0, 0, 0})), "partial length");
        eof(() -> KafkaWire.readFrame(new ByteArrayInputStream(Arrays.copyOf(framed, framed.length - 1))), "partial body");
        bad(() -> KafkaWire.readFrame(new ByteArrayInputStream(new byte[]{(byte) 0xff, -1, -1, -1})), "negative size");
        bad(() -> KafkaWire.readFrame(new ByteArrayInputStream(new byte[]{0x7f, -1, -1, -1})), "huge frame");
        bad(() -> KafkaWire.readFrame(new ByteArrayInputStream(new byte[]{0, 0, 0, 0})), "zero frame");

        byte[] negativeVersion = legacy.clone(); negativeVersion[2] = (byte) 0xff;
        bad(() -> KafkaWire.decodeRequest(negativeVersion), "negative API version");
        byte[] invalidUtf8 = request(18, 0, 0, new byte[0]);
        invalidUtf8[8] = 0; invalidUtf8[9] = 1; invalidUtf8[10] = (byte) 0xff;
        bad(() -> KafkaWire.decodeRequest(invalidUtf8), "malformed UTF8");
        bad(() -> KafkaWire.decodeRequest(new byte[9]), "short header");

        ByteArrayOutputStream v3 = new ByteArrayOutputStream();
        KafkaWire.putCompactString(v3, "kafka-test");
        KafkaWire.putCompactString(v3, "1.0");
        KafkaWire.putUnsigned(v3, 0);
        KafkaWire.Request flexible = KafkaWire.decodeRequest(request(18, 3, 42, v3.toByteArray()));
        ok(flexible.flexible() && flexible.correlationId() == 42, "flexible v3 request header");
        KafkaRequests.apiVersions(flexible);
        byte[] v3response = KafkaProtocolProbe.respond(request(18, 3, 42, v3.toByteArray()));
        ByteBuffer v3buf = ByteBuffer.wrap(v3response).order(ByteOrder.BIG_ENDIAN);
        ok(v3buf.getInt(4) == 42, "v3 correlation in response header");
        ok(v3buf.getShort(8) == 0, "ApiVersions response header v0 (NO tag buffer)");
        byte[] v0response = KafkaProtocolProbe.respond(legacy);
        ok(ByteBuffer.wrap(v0response).getInt(4) == 0x12345678, "v0 response correlation");
        bad(() -> KafkaProtocolProbe.respond(request(0, 3, 10, new byte[0])), "probe does not acknowledge Produce");

        byte[] invalidTags = request(18, 3, 42, v3.toByteArray());
        // Header v2 tag count starts after clientId string, at offset 16.
        int headerTagPos = 8 + 2 + "client".length();
        invalidTags[headerTagPos] = 1;
        bad(() -> KafkaWire.decodeRequest(invalidTags), "header tags missing payload");
        KafkaWire.Cursor nc = new KafkaWire.Cursor(new byte[]{(byte) 0x80, 0});
        bad(nc::unsigned, "noncanonical varuint");
        KafkaWire.Cursor hugeTag = new KafkaWire.Cursor(new byte[]{65});
        bad(hugeTag::tags, "tag bound");

        byte[] batch = validBatch();
        ok(batch.length == 69, "fixture batch bytes");
        ok(KafkaWire.parseBatches(batch).size() == 1, "magic2 CRC32C batch");
        ok(KafkaWire.parseBatches(batch).get(0).recordCount() == 1, "record count");
        byte[] two = new byte[batch.length * 2];
        System.arraycopy(batch, 0, two, 0, batch.length);
        System.arraycopy(batch, 0, two, batch.length, batch.length);
        ok(KafkaWire.parseBatches(two).size() == 2, "concatenated batches");
        byte[] corrupt = batch.clone(); corrupt[corrupt.length - 2] ^= 1;
        bad(() -> KafkaWire.parseBatches(corrupt), "CRC32C corruption");
        byte[] malformedRecord = batch.clone();
        malformedRecord[66] = 6; // valueLength 3, but only one byte is present
        recalcCrc(malformedRecord);
        bad(() -> KafkaWire.parseBatches(malformedRecord), "CRC-valid malformed record still rejected");
        byte[] malformedCount = batch.clone();
        malformedCount[60] = 2;
        recalcCrc(malformedCount);
        bad(() -> KafkaWire.parseBatches(malformedCount), "CRC-valid record count mismatch");
        byte[] compressed = batch.clone();
        compressed[22] = 1; // gzip compression bit (without compression)
        recalcCrc(compressed);
        bad(() -> KafkaRequests.produceV3(produceBody(compressed)), "compressed Produce fail closed");
        byte[] badMagic = batch.clone(); badMagic[16] = 1;
        bad(() -> KafkaWire.parseBatches(badMagic), "reject legacy magic");
        byte[] badLength = batch.clone(); badLength[11] = (byte) 0xff;
        bad(() -> KafkaWire.parseBatches(badLength), "invalid batch length");
        byte[] badCount = batch.clone(); badCount[60] = (byte) 0xff;
        bad(() -> KafkaWire.parseBatches(badCount), "invalid count");
        bad(() -> KafkaWire.parseBatches(new byte[0]), "empty batch");
        bad(() -> KafkaWire.parseBatches(Arrays.copyOf(batch, batch.length - 1)), "torn batch");

        KafkaRequests.Produce produced = KafkaRequests.produceV3(produceBody(batch));
        ok(produced.acks() == 1 && produced.partitions().size() == 1, "Produce v3 parsed");
        ok(Arrays.equals(batch, produced.partitions().get(0).recordBatches()), "batch opaque bytes preserved");
        byte[] pBad = produceBody(corrupt);
        bad(() -> KafkaRequests.produceV3(pBad), "Produce rejects corrupt batch");

        KafkaRequests.Fetch fetched = KafkaRequests.fetchV4(fetchBody(500));
        ok(fetched.partitions().size() == 1 && fetched.partitions().get(0).offset() == 0, "Fetch v4 parsed");
        bad(() -> KafkaRequests.fetchV4(fetchBody(-1)), "Fetch v4 rejects negative max wait");

        ByteArrayOutputStream metadata = new ByteArrayOutputStream();
        KafkaWire.putI32(metadata, 1); str(metadata, "events");
        ok(KafkaRequests.metadataV0(metadata.toByteArray()).topics().get(0).equals("events"), "Metadata v0");
        ByteArrayOutputStream offsets = new ByteArrayOutputStream();
        KafkaWire.putI32(offsets, -1); KafkaWire.putI32(offsets, 1);
        str(offsets, "events"); KafkaWire.putI32(offsets, 1);
        KafkaWire.putI32(offsets, 0); KafkaWire.putI64(offsets, -1);
        ok(KafkaRequests.listOffsetsV1(offsets.toByteArray()).partitions().size() == 1, "ListOffsets v1");

        Random random = new Random(77);
        for (int i = 0; i < 1500; i++) {
            byte[] junk = new byte[random.nextInt(150)];
            random.nextBytes(junk);
            try { KafkaWire.decodeRequest(junk); } catch (KafkaWire.Malformed expected) { }
            try { KafkaWire.parseBatches(junk); } catch (KafkaWire.Malformed expected) { }
        }
        ok(true, "1500 deterministic malformed request/batch fuzz cases contained");
        System.out.println("HOST_ONLY_KAFKA_WIRE_PASS assertions=" + checks
                + " fuzz_cases=1500 ATTO_GUEST=NOT_EXECUTED BROKER=NOT_IMPLEMENTED");
    }
}
