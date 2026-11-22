package com.minikafka;

import java.util.Arrays;

public record LogRecord(long offset, byte[] payload, long timestamp) {
    public LogRecord {
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be non-negative");
        }
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        payload = Arrays.copyOf(payload, payload.length);
    }

    public LogRecord(long offset, byte[] payload) {
        this(offset, payload, 0L);
    }

    public LogRecord(long offset, long timestamp, byte[] payload) {
        this(offset, payload, timestamp);
    }

    @Override
    public byte[] payload() {
        return Arrays.copyOf(payload, payload.length);
    }
}
