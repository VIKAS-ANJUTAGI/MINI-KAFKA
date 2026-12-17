package com.minikafka;

/** Immutable topic configuration persisted by {@link TopicManager}. */
public record TopicMetadata(String topicName, int partitionCount) {
    public static final int MAX_PARTITION_COUNT = 10_000;

    public TopicMetadata {
        TopicNames.validate(topicName);
        if (partitionCount < 1 || partitionCount > MAX_PARTITION_COUNT) {
            throw new IllegalArgumentException(
                    "partitionCount must be between 1 and " + MAX_PARTITION_COUNT);
        }
    }
}
