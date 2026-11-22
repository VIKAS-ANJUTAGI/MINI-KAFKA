package com.minikafka;

public record TimestampEntry(long timestamp, long offset, long position) {
    public TimestampEntry {
        if (offset < 0 || position < 0) {
            throw new IllegalArgumentException("offset and position must be non-negative");
        }
    }
}
