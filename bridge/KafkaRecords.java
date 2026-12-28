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
        if (count < 0 || count > 100_000 || lastOffsetDelta < 0)
            throw new KafkaWire.Malformed("invalid record count/offset bounds");
        Reader c = new Reader(bytes, start, start + size);
        int last = -1;
        for (int i = 0; i < count; i++) {
            int n = c.signedVarInt();
            if (n < 0 || n > c.remaining())
                throw new KafkaWire.Malformed("invalid record length");
            int recordEnd = c.pos + n;
            Reader record = new Reader(bytes, c.pos, recordEnd);
            int attrs = record.u8();
            if (attrs != 0) throw new KafkaWire.Malformed("unsupported record attributes");
            record.signedVarLong(); // timestamp delta, may be negative
            int offsetDelta = record.signedVarInt();
            if (offsetDelta <= last || offsetDelta > lastOffsetDelta)
                throw new KafkaWire.Malformed("unordered record offsets");
            last = offsetDelta;
            int keyLength = record.signedVarInt();
            if (keyLength < -1 || keyLength > KafkaWire.MAX_FRAME)
                throw new KafkaWire.Malformed("invalid record key length");
            if (keyLength >= 0) record.skip(keyLength);
            int valueLength = record.signedVarInt();
            if (valueLength < -1 || valueLength > KafkaWire.MAX_FRAME)
                throw new KafkaWire.Malformed("invalid record value length");
            if (valueLength >= 0) record.skip(valueLength);
            int headers = record.signedVarInt();
            if (headers < 0 || headers > 128) throw new KafkaWire.Malformed("record header count");
            for (int h = 0; h < headers; h++) {
                int nameLength = record.signedVarInt();
                if (nameLength < 0 || nameLength > 1024) throw new KafkaWire.Malformed("header name length");
                record.skip(nameLength);
                int headerValueLength = record.signedVarInt();
                if (headerValueLength < -1 || headerValueLength > KafkaWire.MAX_FRAME)
                    throw new KafkaWire.Malformed("header value length");
                if (headerValueLength >= 0) record.skip(headerValueLength);
            }
            if (record.remaining() != 0) throw new KafkaWire.Malformed("record length mismatch");
            c.pos = recordEnd;
        }
        // Stored/Fetch batches may retain a larger lastOffsetDelta after
        // compaction (including empty batches); do not reject them here.
        // Produce admission enforces contiguity via KafkaWire.parseProduceBatches.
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
