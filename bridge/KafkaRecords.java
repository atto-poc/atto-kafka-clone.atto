/**
 * Bounded, zero-copy parser for the records inside UNCOMPRESSED Kafka magic-2 batches.
 * Valid CRC alone is not enough: every signed varint, key, value and header must fit.
 * Compressed batches must be rejected at Produce admission until codecs are implemented.
 */
public final class KafkaRecords {
    private KafkaRecords() { }

    public static void validateUncompressed(byte[] bytes, int start, int size,
                                            int count, int lastOffsetDelta) throws KafkaWire.Malformed {
        if (start < 0 || size < 0 || start > bytes.length || size > bytes.length - start)
            throw new KafkaWire.Malformed("record region out of bounds");
        Reader c = new Reader(bytes, start, start + size);
        int last = -1;
        for (int i = 0; i < count; i++) {
            int n = c.signedVarInt();
            if (n < 0 || n > c.remaining())
                throw new KafkaWire.Malformed("invalid record length");
            int recordEnd = c.pos + n;
            int attrs = c.u8();
            if (attrs != 0) throw new KafkaWire.Malformed("unsupported record attributes");
            c.signedVarLong(); // timestamp delta, may be negative
            int offsetDelta = c.signedVarInt();
            if (offsetDelta <= last || offsetDelta > lastOffsetDelta)
                throw new KafkaWire.Malformed("unordered record offsets");
            last = offsetDelta;
            int keyLength = c.signedVarInt();
            if (keyLength < -1 || keyLength > KafkaWire.MAX_FRAME)
                throw new KafkaWire.Malformed("invalid record key length");
            if (keyLength >= 0) c.skip(keyLength);
            int valueLength = c.signedVarInt();
            if (valueLength < -1 || valueLength > KafkaWire.MAX_FRAME)
                throw new KafkaWire.Malformed("invalid record value length");
            if (valueLength >= 0) c.skip(valueLength);
            int headers = c.signedVarInt();
            if (headers < 0 || headers > 128) throw new KafkaWire.Malformed("record header count");
            for (int h = 0; h < headers; h++) {
                int nameLength = c.signedVarInt();
                if (nameLength < 0 || nameLength > 1024) throw new KafkaWire.Malformed("header name length");
                c.skip(nameLength);
                int headerValueLength = c.signedVarInt();
                if (headerValueLength < -1 || headerValueLength > KafkaWire.MAX_FRAME)
                    throw new KafkaWire.Malformed("header value length");
                if (headerValueLength >= 0) c.skip(headerValueLength);
            }
            if (c.pos != recordEnd) throw new KafkaWire.Malformed("record length mismatch");
        }
        // An authenticated batch header cannot invent a later logical offset:
        // the last decoded record must agree with lastOffsetDelta, including
        // empty batches. Sparse intermediate record offsets are still allowed.
        if (last != (count == 0 ? -1 : lastOffsetDelta) || (count == 0 && lastOffsetDelta != 0))
            throw new KafkaWire.Malformed("last record offset delta mismatch");
        if (c.remaining() != 0) throw new KafkaWire.Malformed("trailing record data");
    }

    private static final class Reader {
        final byte[] bytes;
        final int limit;
        int pos;

        Reader(byte[] bytes, int start, int limit) {
            this.bytes = bytes;
            this.pos = start;
            this.limit = limit;
        }

        int remaining() { return limit - pos; }

        int u8() throws KafkaWire.Malformed {
            if (remaining() < 1) throw new KafkaWire.Malformed("truncated record field");
            return Byte.toUnsignedInt(bytes[pos++]);
        }

        void skip(int n) throws KafkaWire.Malformed {
            if (n < 0 || n > remaining()) throw new KafkaWire.Malformed("record overrun");
            pos += n;
        }

        int signedVarInt() throws KafkaWire.Malformed {
            long raw = 0;
            for (int i = 0; i < 5; i++) {
                int b = u8();
                if (i == 4 && (b & 0xf0) != 0) throw new KafkaWire.Malformed("record varint overflow");
                raw |= (long) (b & 0x7f) << (7 * i);
                if ((b & 0x80) == 0) {
                    if (i > 0 && b == 0) throw new KafkaWire.Malformed("noncanonical record varint");
                    int value = (int) raw;
                    return (value >>> 1) ^ -(value & 1);
                }
            }
            throw new KafkaWire.Malformed("unterminated record varint");
        }

        long signedVarLong() throws KafkaWire.Malformed {
            long raw = 0;
            for (int i = 0; i < 10; i++) {
                int b = u8();
                if (i == 9 && (b & 0xfe) != 0) throw new KafkaWire.Malformed("record varlong overflow");
                raw |= (long) (b & 0x7f) << (7 * i);
                if ((b & 0x80) == 0) {
                    if (i > 0 && b == 0) throw new KafkaWire.Malformed("noncanonical record varlong");
                    return (raw >>> 1) ^ -(raw & 1L);
                }
            }
            throw new KafkaWire.Malformed("unterminated record varlong");
        }
    }
}
