package com.minikafka;

import java.util.Arrays;

public record LogRecord(long offset, byte[] payload) {
    public LogRecord {
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be non-negative");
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
}
