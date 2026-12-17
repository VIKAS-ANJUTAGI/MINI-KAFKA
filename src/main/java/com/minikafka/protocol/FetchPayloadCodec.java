package com.minikafka.protocol;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

/** Encodes complete fetch records inside the existing opaque fetch payload field. */
public final class FetchPayloadCodec {
    public static final int MAX_RECORDS = 1_024;
    public static final int RECORD_HEADER_SIZE = Long.BYTES * 2 + Integer.BYTES;
    private static final int BATCH_HEADER_SIZE = Integer.BYTES;

    private FetchPayloadCodec() {
    }

    public static byte[] encode(List<FetchRecord> records) {
        if (records == null) {
            throw new IllegalArgumentException("records must not be null");
        }
        if (records.isEmpty()) {
            return new byte[0];
        }
        if (records.size() > MAX_RECORDS) {
            throw new IllegalArgumentException("too many fetch records");
        }

        int size = encodedSize(records);
        ByteBuffer output = ByteBuffer.allocate(size).order(ByteOrder.BIG_ENDIAN);
        output.putInt(records.size());
        for (FetchRecord record : records) {
            output.putLong(record.offset());
            output.putLong(record.timestamp());
            output.putInt(record.payloadLength());
            output.put(record.payloadView());
        }
        return output.array();
    }

    public static List<FetchRecord> decode(byte[] payload) throws MalformedFrameException {
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        if (payload.length == 0) {
            return List.of();
        }
        if (payload.length < BATCH_HEADER_SIZE) {
            throw new MalformedFrameException("Truncated fetch record batch");
        }

        ByteBuffer input = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
        int count = input.getInt();
        if (count < 1 || count > MAX_RECORDS
                || count > input.remaining() / RECORD_HEADER_SIZE) {
            throw new MalformedFrameException("Invalid fetch record count: " + count);
        }
        List<FetchRecord> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            long offset = input.getLong();
            long timestamp = input.getLong();
            int payloadLength = input.getInt();
            if (payloadLength < 0 || payloadLength > input.remaining()) {
                throw new MalformedFrameException("Invalid fetch record payload length");
            }
            byte[] recordPayload = new byte[payloadLength];
            input.get(recordPayload);
            try {
                records.add(new FetchRecord(offset, timestamp, recordPayload));
            } catch (IllegalArgumentException e) {
                throw new MalformedFrameException("Invalid fetch record", e);
            }
        }
        if (input.hasRemaining()) {
            throw new MalformedFrameException("Trailing bytes in fetch record batch");
        }
        return List.copyOf(records);
    }

    public static int encodedSize(List<FetchRecord> records) {
        if (records == null) {
            throw new IllegalArgumentException("records must not be null");
        }
        if (records.isEmpty()) {
            return 0;
        }
        if (records.size() > MAX_RECORDS) {
            throw new IllegalArgumentException("too many fetch records");
        }
        long size = BATCH_HEADER_SIZE;
        for (FetchRecord record : records) {
            if (record == null) {
                throw new IllegalArgumentException("record must not be null");
            }
            size += (long) RECORD_HEADER_SIZE + record.payloadLength();
            if (size > ProtocolConstants.MAX_BODY_SIZE) {
                throw new IllegalArgumentException("fetch record batch exceeds frame limit");
            }
        }
        return (int) size;
    }

    public static int encodedRecordSize(FetchRecord record) {
        if (record == null) {
            throw new IllegalArgumentException("record must not be null");
        }
        return RECORD_HEADER_SIZE + record.payloadLength();
    }
}
