import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * Host-only Kafka binary boundary codec, NOT a broker or an Atto guest.
 * Security contract: all allocations bounded before read; fail closed.
 * Kafka numbers use network (big-endian) byte order.
 */
public final class KafkaWire {
    public static final int MAX_FRAME = 8 * 1024 * 1024;
    public static final int MAX_CLIENT_ID = 1024;
    public static final int MAX_STRING = 16 * 1024;
    public static final int MAX_TOPICS = 128;
    public static final int MAX_PARTITIONS = 4096;
    public static final int MAX_TAGS = 64;
    private static final int BATCH_HEADER_SIZE = 61;

    private KafkaWire() { }

    public static final class Malformed extends IOException {
        public Malformed(String message) { super(message); }
    }

    public record Request(short apiKey, short apiVersion, int correlationId,
                          String clientId, byte[] body, boolean flexible) { }

    public static byte[] readFrame(InputStream in) throws IOException {
        int first = in.read();
        if (first == -1) return null;
        byte[] len = new byte[4];
        len[0] = (byte) first;
        readExactly(in, len, 1, 3);
        int size = ByteBuffer.wrap(len).order(ByteOrder.BIG_ENDIAN).getInt();
        if (size < 10 || size > MAX_FRAME) {
            throw new Malformed("invalid Kafka frame length");
        }
        byte[] payload = new byte[size];
        readExactly(in, payload, 0, size);
        return payload;
    }

    private static void readExactly(InputStream in, byte[] dest, int start, int size) throws IOException {
        int p = start;
        int end = start + size;
        while (p < end) {
            int n = in.read(dest, p, end - p);
            if (n < 0) throw new EOFException("truncated Kafka frame");
            if (n == 0) {
                int b = in.read();
                if (b < 0) throw new EOFException("truncated Kafka frame");
                dest[p++] = (byte) b;
            } else {
                p += n;
            }
        }
    }

    public static boolean flexibleHeader(int apiKey, int version) {
        return switch (apiKey) {
            case 18 -> version >= 3; // ApiVersions
            case 3 -> version >= 9;  // Metadata
            case 0 -> version >= 9;  // Produce
            case 1 -> version >= 12; // Fetch
            case 2 -> version >= 6;  // ListOffsets
            default -> false;        // Explicitly no general unknown-flexible guess
        };
    }

    public static Request decodeRequest(byte[] payload) throws Malformed {
        if (payload.length < 10 || payload.length > MAX_FRAME) throw new Malformed("request size");
        Cursor c = new Cursor(payload);
        short api = c.i16();
        short version = c.i16();
        int correlation = c.i32();
        if (api < 0 || version < 0) throw new Malformed("negative API key/version");
        boolean flexible = flexibleHeader(api, version);
        // Request header client_id is nullable STRING even for flexible header v2.
        String clientId = c.legacyString(true, MAX_CLIENT_ID);
        if (flexible) c.tags();
        return new Request(api, version, correlation, clientId, c.remainingBytes(), flexible);
    }

    public static byte[] responseFrame(Request request, byte[] responseBody) throws Malformed {
        if (responseBody.length > MAX_FRAME - 12) throw new Malformed("response too large");
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        putI32(payload, request.correlationId());
        if (request.flexible() && request.apiKey() != 18) putUnsigned(payload, 0); // ApiVersions response always uses v0
        payload.writeBytes(responseBody);
        byte[] bytes = payload.toByteArray();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        putI32(out, bytes.length);
        out.writeBytes(bytes);
        return out.toByteArray();
    }

    public static byte[] requestFrame(byte[] payload) throws Malformed {
        if (payload.length < 10 || payload.length > MAX_FRAME) throw new Malformed("bad outgoing frame size");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        putI32(out, payload.length);
        out.writeBytes(payload);
        return out.toByteArray();
    }

    public static void putI16(ByteArrayOutputStream out, int value) {
        out.write((value >>> 8) & 0xff);
        out.write(value & 0xff);
    }

    public static void putI32(ByteArrayOutputStream out, int value) {
        out.write((value >>> 24) & 0xff);
        out.write((value >>> 16) & 0xff);
        out.write((value >>> 8) & 0xff);
        out.write(value & 0xff);
    }

    public static void putI64(ByteArrayOutputStream out, long value) {
        putI32(out, (int) (value >>> 32));
        putI32(out, (int) value);
    }

    public static void putUnsigned(ByteArrayOutputStream out, int value) {
        if (value < 0) throw new IllegalArgumentException("negative unsigned varint");
        int v = value;
        while ((v & ~0x7f) != 0) {
            out.write((v & 0x7f) | 0x80);
            v >>>= 7;
        }
        out.write(v);
    }

    public static void putCompactString(ByteArrayOutputStream out, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        putUnsigned(out, bytes.length + 1);
        out.writeBytes(bytes);
    }

    /** Exact record batch framing and CRC32C, no assumption about compression or record validity. */
    public static List<Batch> parseBatches(byte[] bytes) throws Malformed {
        if (bytes.length == 0 || bytes.length > MAX_FRAME) throw new Malformed("empty/oversize batch");
        ArrayList<Batch> result = new ArrayList<>();
        int pos = 0;
        while (pos < bytes.length) {
            if (bytes.length - pos < BATCH_HEADER_SIZE) throw new Malformed("truncated batch header");
            ByteBuffer header = ByteBuffer.wrap(bytes, pos, bytes.length - pos).order(ByteOrder.BIG_ENDIAN);
            long base = header.getLong();
            int declaredLength = header.getInt();
            if (declaredLength < BATCH_HEADER_SIZE - 12 || declaredLength > MAX_FRAME - 12) {
                throw new Malformed("invalid batchLength");
            }
            long total = (long) declaredLength + 12L;
            if (total > bytes.length - pos) throw new Malformed("incomplete batch");
            int batchSize = (int) total;
            int leaderEpoch = header.getInt();
            int magic = Byte.toUnsignedInt(header.get());
            int crc = header.getInt();
            if (magic != 2) throw new Malformed("unsupported Kafka batch magic");
            int attributes = Short.toUnsignedInt(header.getShort());
            int delta = header.getInt();
            long firstTimestamp = header.getLong();
            long maxTimestamp = header.getLong();
            long producerId = header.getLong();
            short producerEpoch = header.getShort();
            int baseSequence = header.getInt();
            int recordCount = header.getInt();
            if (base < 0 || delta < 0 || base > Long.MAX_VALUE - (long) delta
                    || recordCount < 0 || recordCount > 100_000
                    || (recordCount > 0 && delta < recordCount - 1)
                    || (attributes & 0x7) > 4) {
                throw new Malformed("invalid batch metadata");
            }
            // CRC excludes base offset, length, leader epoch, magic and CRC itself.
            CRC32C computed = new CRC32C();
            computed.update(bytes, pos + 21, batchSize - 21);
            if ((int) computed.getValue() != crc) throw new Malformed("CRC32C mismatch");
            if ((attributes & 0x7) == 0) KafkaRecords.validateUncompressed(bytes, pos + BATCH_HEADER_SIZE,
                    batchSize - BATCH_HEADER_SIZE, recordCount, delta);
            result.add(new Batch(base, delta, leaderEpoch, attributes, recordCount,
                    firstTimestamp, maxTimestamp, producerId, producerEpoch, baseSequence, batchSize));
            if (result.size() > 8192) throw new Malformed("too many batches");
            pos += batchSize;
        }
        return List.copyOf(result);
    }

    /**
     * Client Produce admission for this uncompressed append-only profile.
     * Stored/Fetch batches may retain original offsets after compaction,
     * including an empty batch. Do not apply this stricter rule to them.
     * The shared record parser already enforces strictly increasing deltas;
     * count == lastOffsetDelta + 1 therefore implies contiguous deltas 0..n-1.
     */
    public static List<Batch> parseProduceBatches(byte[] bytes) throws Malformed {
        List<Batch> batches = parseBatches(bytes);
        for (Batch batch : batches) {
            if ((batch.attributes() & 0x7) != 0)
                throw new Malformed("compressed records not yet supported");
            if (batch.recordCount() == 0
                    || (long) batch.recordCount() != (long) batch.lastOffsetDelta() + 1L)
                throw new Malformed("noncontiguous Produce record offsets");
        }
        return batches;
    }

    public record Batch(long baseOffset, int lastOffsetDelta, int leaderEpoch, int attributes,
                        int recordCount, long firstTimestamp, long maxTimestamp,
                        long producerId, short producerEpoch, int baseSequence, int byteLength) { }

    public static final class Cursor {
        private final byte[] data;
        private int pos;

        public Cursor(byte[] data) { this.data = data; }

        public int remaining() { return data.length - pos; }

        private void need(int bytes) throws Malformed {
            if (bytes < 0 || bytes > remaining()) throw new Malformed("truncated or negative field length");
        }

        public int u8() throws Malformed { need(1); return Byte.toUnsignedInt(data[pos++]); }
        public short i8() throws Malformed { need(1); return data[pos++]; }

        public short i16() throws Malformed {
            need(2);
            return (short) ((u8() << 8) | u8());
        }

        public int i32() throws Malformed {
            need(4);
            return (u8() << 24) | (u8() << 16) | (u8() << 8) | u8();
        }

        public long i64() throws Malformed {
            return ((long) i32() << 32) | (i32() & 0xffffffffL);
        }

        public int unsigned() throws Malformed {
            int result = 0;
            for (int i = 0; i < 5; i++) {
                int b = u8();
                if (i == 4 && (b & 0xf0) != 0) throw new Malformed("varuint overflow");
                result |= (b & 0x7f) << (7 * i);
                if ((b & 0x80) == 0) {
                    if (i > 0 && b == 0) throw new Malformed("noncanonical varuint");
                    if (result < 0) throw new Malformed("unsigned varint overflow");
                    return result;
                }
            }
            throw new Malformed("unterminated varuint");
        }

        public byte[] bytes(int length) throws Malformed {
            need(length);
            byte[] out = new byte[length];
            System.arraycopy(data, pos, out, 0, length);
            pos += length;
            return out;
        }

        public byte[] remainingBytes() throws Malformed { return bytes(remaining()); }

        public String legacyString(boolean nullable, int max) throws Malformed {
            short length = i16();
            if (length == -1 && nullable) return null;
            if (length < 0 || length > max) throw new Malformed("legacy string size");
            return strictUtf8(bytes(length));
        }

        public String compactString(boolean nullable, int max) throws Malformed {
            int encodedLength = unsigned();
            if (encodedLength == 0 && nullable) return null;
            if (encodedLength < 1 || encodedLength - 1 > max) throw new Malformed("compact string size");
            return strictUtf8(bytes(encodedLength - 1));
        }

        public byte[] nullableBytes(int max) throws Malformed {
            int length = i32();
            if (length == -1) return null;
            if (length < 0 || length > max) throw new Malformed("nullable bytes size");
            return bytes(length);
        }

        public int arrayCount(int max) throws Malformed {
            int count = i32();
            if (count < 0 || count > max) throw new Malformed("array count out of bounds");
            return count;
        }

        public void tags() throws Malformed {
            int n = unsigned();
            if (n > MAX_TAGS) throw new Malformed("too many header tags");
            int previous = -1;
            for (int i = 0; i < n; i++) {
                int tag = unsigned();
                if (tag <= previous) throw new Malformed("duplicate or unsorted tag");
                previous = tag;
                int size = unsigned();
                if (size > 65536) throw new Malformed("tag too large");
                bytes(size);
            }
        }

        public void atEnd() throws Malformed {
            if (remaining() != 0) throw new Malformed("trailing request bytes");
        }
    }

    private static String strictUtf8(byte[] bytes) throws Malformed {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException ex) {
            throw new Malformed("invalid UTF-8");
        }
    }
}
