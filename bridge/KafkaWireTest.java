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

    public static byte[] validBatch() {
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

    public static void recalcCrc(byte[] batch) {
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
        byte[] v4req = request(18, 4, 43, v3.toByteArray());
        KafkaWire.Request flexibleV4 = KafkaWire.decodeRequest(v4req);
        KafkaRequests.apiVersions(flexibleV4);
        ok(flexibleV4.flexible() && flexibleV4.correlationId() == 43,
                "ApiVersions v4 flexible request admitted");
        byte[] v4response = KafkaAttoTcpBridge.versions(flexibleV4);
        ok(ByteBuffer.wrap(v4response).order(ByteOrder.BIG_ENDIAN).getInt(4) == 43,
                "ApiVersions v4 response header correlation preserved");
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
        String goldenHex = java.nio.file.Files.readString(
                java.nio.file.Path.of(System.getProperty("kafka.golden.hex"))).trim();
        ok(java.util.HexFormat.of().formatHex(batch).equals(goldenHex),
                "Java batch encoding exactly equals independent Rust golden fixture");
        ok(batch.length == 69, "fixture batch bytes");
        ok(KafkaWire.parseBatches(batch).size() == 1, "magic2 CRC32C batch");
        ok(KafkaWire.parseBatches(batch).get(0).recordCount() == 1, "record count");
        byte[] two = new byte[batch.length * 2];
        System.arraycopy(batch, 0, two, 0, batch.length);
        System.arraycopy(batch, 0, two, batch.length, batch.length);
        ok(KafkaWire.parseBatches(two).size() == 2, "concatenated batches");
        byte[] overflowOffset = batch.clone();
        ByteBuffer.wrap(overflowOffset).order(ByteOrder.BIG_ENDIAN).putLong(0, Long.MAX_VALUE);
        ByteBuffer.wrap(overflowOffset).order(ByteOrder.BIG_ENDIAN).putInt(23, 1);
        recalcCrc(overflowOffset);
        bad(() -> KafkaWire.parseBatches(overflowOffset), "CRC-valid batch offset overflow");
        byte[] maxOffset = batch.clone();
        ByteBuffer.wrap(maxOffset).order(ByteOrder.BIG_ENDIAN).putLong(0, Long.MAX_VALUE);
        ok(KafkaWire.parseBatches(maxOffset).get(0).baseOffset() == Long.MAX_VALUE,
                "maximum non-overflowing batch base offset");
        byte[] corrupt = batch.clone(); corrupt[corrupt.length - 2] ^= 1;
        bad(() -> KafkaWire.parseBatches(corrupt), "CRC32C corruption");
        byte[] malformedRecord = batch.clone();
        malformedRecord[66] = 6; // valueLength 3, but only one byte is present
        recalcCrc(malformedRecord);
        bad(() -> KafkaWire.parseBatches(malformedRecord), "CRC-valid malformed record still rejected");
        // A first record cannot borrow bytes from the next record's region.
        // Both records have valid local shapes when separately framed.
        byte[] adjacent = new byte[]{14, 0, 0, 0, 1, 2, 65, 0,
                                     14, 0, 0, 2, 1, 2, 66, 0};
        KafkaRecords.validateUncompressed(adjacent, 0, adjacent.length, 2, 1);
        ok(true, "two independent record regions admitted");
        byte[] crossing = adjacent.clone();
        crossing[0] = 10; // declare five body bytes; value/header lie beyond boundary
        bad(() -> KafkaRecords.validateUncompressed(crossing, 0, crossing.length, 2, 1),
                "record cannot read bytes of adjacent region");
        byte[] zeroBody = adjacent.clone(); zeroBody[0] = 0;
        bad(() -> KafkaRecords.validateUncompressed(zeroBody, 0, zeroBody.length, 2, 1),
                "empty record cannot borrow adjacent bytes");
        bad(() -> KafkaRecords.validateUncompressed(new byte[0], 0, 0, -1, 0),
                "negative count rejected at public validator");
        bad(() -> KafkaRecords.validateUncompressed(new byte[0], 0, 0, 0, -1),
                "negative delta rejected at public validator");
        byte[] malformedCount = batch.clone();
        malformedCount[60] = 2;
        recalcCrc(malformedCount);
        bad(() -> KafkaWire.parseBatches(malformedCount), "CRC-valid record count mismatch");
byte[] inflatedLastOffset = batch.clone();
        inflatedLastOffset[26] = 3; // header lastOffsetDelta=3, sole record offsetDelta=0
        recalcCrc(inflatedLastOffset);
        bad(() -> KafkaRequests.produceV3(produceBody(inflatedLastOffset)),
                "CRC-valid phantom final record offset must be rejected at Produce admission");
// Compaction retains the original last offset, even if the tail is removed.
        byte[] compactedTail = batch.clone();
        ByteBuffer.wrap(compactedTail).order(ByteOrder.BIG_ENDIAN).putInt(23, 3);
        recalcCrc(compactedTail);
        ok(KafkaWire.parseBatches(compactedTail).get(0).lastOffsetDelta() == 3,
                "stored compacted tail keeps original last offset");
        bad(() -> KafkaRequests.produceV3(produceBody(compactedTail)),
                "Produce cannot invent a later offset");
        byte[] emptyCompacted = Arrays.copyOf(batch, 61); // magic-2 fixed header bytes
        ByteBuffer emptyHeader = ByteBuffer.wrap(emptyCompacted).order(ByteOrder.BIG_ENDIAN);
        emptyHeader.putInt(8, emptyCompacted.length - 12);
        emptyHeader.putInt(23, 3);
        emptyHeader.putInt(57, 0);
        recalcCrc(emptyCompacted);
        ok(KafkaWire.parseBatches(emptyCompacted).get(0).recordCount() == 0,
                "empty compacted batch is structurally valid");
        bad(() -> KafkaRequests.produceV3(produceBody(emptyCompacted)),
                "Produce must contain at least one record");
        byte[] sparseFirst = batch.clone();
        ByteBuffer.wrap(sparseFirst).order(ByteOrder.BIG_ENDIAN).putInt(23, 1);
        sparseFirst[64] = 2; // sole record offsetDelta 1 (zig-zag encoded)
        recalcCrc(sparseFirst);
        ok(KafkaWire.parseBatches(sparseFirst).get(0).lastOffsetDelta() == 1,
                "stored batch may omit first record");
        bad(() -> KafkaRequests.produceV3(produceBody(sparseFirst)),
                "Produce cannot start at nonzero relative offset");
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
        ByteArrayOutputStream txBody = new ByteArrayOutputStream();
        str(txBody, "tx-1");
        byte[] baseBody = produceBody(batch);
        txBody.writeBytes(Arrays.copyOfRange(baseBody, 2, baseBody.length));
        ok("tx-1".equals(KafkaRequests.produceV3(txBody.toByteArray()).transactionalId()),
                "transactional ID preserved for broker rejection");
        byte[] ctrlBatch = batch.clone();
        ctrlBatch[22] = 0x20; // control batch attribute
        recalcCrc(ctrlBatch);
        ok((KafkaWire.parseBatches(ctrlBatch).get(0).attributes() & 0x20) != 0,
                "control batch flag remains visible to broker");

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
        for (int replica : new int[]{-2, 0, 1, Integer.MAX_VALUE}) {
            byte[] replicaQuery = offsets.toByteArray();
            ByteBuffer.wrap(replicaQuery).putInt(0, replica);
            bad(() -> KafkaRequests.listOffsetsV1(replicaQuery), "unsupported replica ListOffsets");
        }

        KafkaWire.Cursor metadataResponse = new KafkaWire.Cursor(
                KafkaResponses.metadataV0("events", 0, "127.0.0.1", 9092, 1));
        ok(metadataResponse.i32() == 1, "Metadata response broker count");
        ok(metadataResponse.i32() == 1, "Metadata response broker id");
        ok("127.0.0.1".equals(metadataResponse.legacyString(false, 128)), "Metadata host");
        ok(metadataResponse.i32() == 9092, "Metadata port");
        ok(metadataResponse.i32() == 1 && metadataResponse.i16() == 0,
                "Metadata topic count/error");
        ok("events".equals(metadataResponse.legacyString(false, 249)), "Metadata topic name");
        ok(metadataResponse.i32() == 1 && metadataResponse.i16() == 0,
                "Metadata partition count/error");
        ok(metadataResponse.i32() == 0 && metadataResponse.i32() == 1,
                "Metadata partition/leader");
        ok(metadataResponse.i32() == 1 && metadataResponse.i32() == 1,
                "Metadata replica");
        ok(metadataResponse.i32() == 1 && metadataResponse.i32() == 1,
                "Metadata ISR");
        metadataResponse.atEnd();

        KafkaWire.Cursor metadataV1 = new KafkaWire.Cursor(
                KafkaResponses.metadataV1("events", 0, "127.0.0.1", 9092, 1));
        ok(metadataV1.i32() == 1 && metadataV1.i32() == 1,
                "Metadata v1 broker count/id");
        ok("127.0.0.1".equals(metadataV1.legacyString(false, 128))
                && metadataV1.i32() == 9092
                && metadataV1.legacyString(true, 128) == null,
                "Metadata v1 host, port, null rack");
        ok(metadataV1.i32() == 1 && metadataV1.i32() == 1,
                "Metadata v1 controller and topic count");
        ok(metadataV1.i16() == 0
                && "events".equals(metadataV1.legacyString(false, 249))
                && metadataV1.u8() == 0,
                "Metadata v1 topic and is_internal");
        ok(metadataV1.i32() == 1 && metadataV1.i16() == 0
                && metadataV1.i32() == 0 && metadataV1.i32() == 1,
                "Metadata v1 partition and leader");
        ok(metadataV1.i32() == 1 && metadataV1.i32() == 1
                && metadataV1.i32() == 1 && metadataV1.i32() == 1,
                "Metadata v1 replicas and ISR");
        metadataV1.atEnd();

        KafkaWire.Cursor produceResponse = new KafkaWire.Cursor(
                KafkaResponses.produceV3("events", 0, (short) 0, 10, -1));
        ok(produceResponse.i32() == 1
                && "events".equals(produceResponse.legacyString(false, 249)), "Produce response topic");
        ok(produceResponse.i32() == 1 && produceResponse.i32() == 0
                && produceResponse.i16() == 0, "Produce response partition/error");
        ok(produceResponse.i64() == 10 && produceResponse.i64() == -1
                && produceResponse.i32() == 0, "Produce response offset/time/throttle");
        produceResponse.atEnd();
        bad(() -> KafkaResponses.produceV3("events", 0, (short) 0, -1, -1),
                "no fabricated successful Produce offset");

        KafkaWire.Cursor fetchResponse = new KafkaWire.Cursor(
                KafkaResponses.fetchV4("events", 0, (short) 0, 11, 11,
                        java.util.List.of(), batch));
        ok(fetchResponse.i32() == 0 && fetchResponse.i32() == 1,
                "Fetch response throttle/topic count");
        ok("events".equals(fetchResponse.legacyString(false, 249)),
                "Fetch response topic");
        ok(fetchResponse.i32() == 1 && fetchResponse.i32() == 0
                && fetchResponse.i16() == 0, "Fetch response partition/error");
        ok(fetchResponse.i64() == 11 && fetchResponse.i64() == 11,
                "Fetch high watermark and stable offset");
        ok(fetchResponse.i32() == 0, "Fetch aborted array");
        ok(Arrays.equals(fetchResponse.nullableBytes(KafkaWire.MAX_FRAME), batch),
                "Fetch records byte-identical");
        fetchResponse.atEnd();
        bad(() -> KafkaResponses.fetchV4("events", 0, (short) 0, 2, 3,
                        java.util.List.of(), null),
                "LSO cannot exceed high watermark");

        KafkaWire.Cursor offsetResponse = new KafkaWire.Cursor(
                KafkaResponses.listOffsetsV1("events", 0, (short) 0, -1, 11));
        ok(offsetResponse.i32() == 1
                && "events".equals(offsetResponse.legacyString(false, 249)),
                "ListOffsets response topic");
        ok(offsetResponse.i32() == 1 && offsetResponse.i32() == 0
                && offsetResponse.i16() == 0, "ListOffsets response partition");
        ok(offsetResponse.i64() == -1 && offsetResponse.i64() == 11,
                "ListOffsets timestamp/offset");
        offsetResponse.atEnd();

        KafkaWire.Request m0 = KafkaWire.decodeRequest(request(18, 0, 31, new byte[0]));
        byte[] advertised = KafkaAttoTcpBridge.versions(m0);
        KafkaWire.Cursor ad = new KafkaWire.Cursor(Arrays.copyOfRange(advertised, 4, advertised.length));
        ok(ad.i32() == 31 && ad.i16() == 0 && ad.i32() == 5,
                "Atto bridge advertises only 5 version-pinned API keys");
        int[] keys = {0, 1, 2, 3, 18};
        int[] versions = {3, 4, 1, 1, 0};
        for (int i = 0; i < keys.length; i++) {
            int key = ad.i16(), min = ad.i16(), max = ad.i16();
            ok(key == keys[i] && min == versions[i] && max >= min,
                    "Atto bridge API range " + keys[i]);
        }
        ad.atEnd();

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
