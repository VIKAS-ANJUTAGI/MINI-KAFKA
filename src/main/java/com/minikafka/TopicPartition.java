package com.minikafka;

/** Immutable identifier for one partition of a topic. */
public record TopicPartition(String topicName, int partitionId) {
    public TopicPartition {
        TopicNames.validate(topicName);
        if (partitionId < 0) {
            throw new IllegalArgumentException("partitionId must be non-negative");
        }
    }
}
