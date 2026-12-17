package com.minikafka.protocol;

import java.util.Arrays;

/** One complete record decoded from a fetch response payload. */
public record FetchRecord(long offset, long timestamp, byte[] payload) {
    public FetchRecord {
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be non-negative");
        }
        if (timestamp < 0) {
            throw new IllegalArgumentException("timestamp must be non-negative");
        }
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        payload = Arrays.copyOf(payload, payload.length);
    }

    @Override
    public byte[] payload() {
        return Arrays.copyOf(payload, payload.length);
    }

    @Override
    public boolean equals(Object other) {
        return this == other
                || other instanceof FetchRecord record
                && offset == record.offset
                && timestamp == record.timestamp
                && Arrays.equals(payload, record.payload);
    }

    @Override
    public int hashCode() {
        int result = Long.hashCode(offset);
        result = 31 * result + Long.hashCode(timestamp);
        return 31 * result + Arrays.hashCode(payload);
    }

    int payloadLength() {
        return payload.length;
    }

    byte[] payloadView() {
        return payload;
    }
}
