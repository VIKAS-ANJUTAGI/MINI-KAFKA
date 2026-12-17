package com.minikafka;

public record ProduceResult(TopicPartition partition, long offset) {
    public ProduceResult {
        if (partition == null) {
            throw new IllegalArgumentException("partition must not be null");
        }
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be non-negative");
        }
    }
}
