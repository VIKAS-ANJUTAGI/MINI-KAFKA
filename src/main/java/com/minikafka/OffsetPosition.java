package com.minikafka;

public record OffsetPosition(long offset, long position) {
    public OffsetPosition {
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be non-negative");
        }
        if (position < 0) {
            throw new IllegalArgumentException("position must be non-negative");
        }
    }
}
