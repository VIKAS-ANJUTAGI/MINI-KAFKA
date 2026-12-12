package com.minikafka;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Path;

import static com.minikafka.PartitionLog.*;

final class RecordCodec {
    private RecordCodec() {}

    enum Fault { INCOMPLETE, CORRUPT_TAIL, CORRUPT }

    static final class DecodeException extends CorruptedLogException {
        final Fault fault;

        DecodeException(Path path, long position, Fault fault, String reason) {
            super(path + ": corruption at byte " + position + ": " + reason);
            this.fault = fault;
        }
    }

    record Frame(long offset, long timestamp, byte[] payload) {
        LogRecord toRecord() {
            return new LogRecord(offset, timestamp, payload);
        }
    }

    static byte[] encode(long offset, long timestamp, byte[] payload, int maxSize) {
        long size = (long) RECORD_HEADER_SIZE + payload.length;
        if (size > maxSize) throw new IllegalArgumentException("record exceeds maximum size");
        ByteBuffer frame = ByteBuffer.allocate((int) size);
        frame.putInt(MAGIC).putInt(RECORD_VERSION).putInt((int) size).putLong(offset)
                .putLong(timestamp).putInt(payload.length).putInt(0).putInt(0).put(payload);
        byte[] bytes = frame.array();
        int crc = LogChecksum.crc32c(bytes, RECORD_HEADER_SIZE - 4, bytes,
                RECORD_HEADER_SIZE, payload.length);
        frame.putInt(RECORD_HEADER_SIZE - 4, crc);
        return bytes;
    }

    // expectedOffset is -1 for indexed lookups and sequential for recovery/index rebuilds.
    static Frame read(RandomAccessFile file, Path path, long position, int maxSize,
                      long expectedOffset) throws IOException {
        long available = file.length() - position;
        if (available < LEGACY_RECORD_HEADER_SIZE) {
            throw new DecodeException(path, position, Fault.INCOMPLETE, "incomplete record header");
        }
        byte[] header = new byte[RECORD_HEADER_SIZE];
        file.seek(position);
        file.readFully(header, 0, LEGACY_RECORD_HEADER_SIZE);
        ByteBuffer fields = ByteBuffer.wrap(header);
        int magic = fields.getInt();
        int version = fields.getInt();
        int headerSize;
        if (version == RECORD_VERSION) {
            headerSize = RECORD_HEADER_SIZE;
            if (available < headerSize) {
                throw new DecodeException(path, position, Fault.INCOMPLETE, "incomplete v2 header");
            }
            file.readFully(header, LEGACY_RECORD_HEADER_SIZE, headerSize - LEGACY_RECORD_HEADER_SIZE);
        } else if (version == LEGACY_RECORD_VERSION) {
            headerSize = LEGACY_RECORD_HEADER_SIZE;
        } else {
            throw new DecodeException(path, position, Fault.CORRUPT, "unsupported record version " + version);
        }
        if (magic != MAGIC) {
            throw new DecodeException(path, position, Fault.CORRUPT, "invalid magic");
        }
        int total = fields.getInt();
        long offset = fields.getLong();
        long timestamp = version == RECORD_VERSION ? fields.getLong() : 0;
        int length = fields.getInt();
        int reserved = fields.getInt();
        int checksum = fields.getInt();
        if (length < 0 || total != (long) headerSize + length || total > maxSize) {
            // Historical active-tail policy also repairs a lone negative-length header.
            Fault kind = length < 0 && available == headerSize ? Fault.CORRUPT_TAIL : Fault.CORRUPT;
            throw new DecodeException(path, position, kind, "invalid record length");
        }
        if (reserved != 0) {
            throw new DecodeException(path, position, Fault.CORRUPT, "non-zero reserved header field");
        }
        if (offset < 0 || (expectedOffset >= 0 && offset != expectedOffset)) {
            throw new DecodeException(path, position, Fault.CORRUPT, "unexpected record offset " + offset);
        }
        if (total > available) {
            throw new DecodeException(path, position, Fault.INCOMPLETE, "incomplete payload");
        }
        byte[] payload = new byte[length];
        file.readFully(payload);
        if (LogChecksum.crc32c(header, headerSize - 4, payload) != checksum) {
            Fault kind = total == available ? Fault.CORRUPT_TAIL : Fault.CORRUPT;
            throw new DecodeException(path, position, kind, "CRC32C mismatch");
        }
        return new Frame(offset, timestamp, payload);
    }
}
