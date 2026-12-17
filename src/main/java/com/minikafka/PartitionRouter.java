package com.minikafka;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** Selects topic partitions without performing storage or network operations. */
public final class PartitionRouter {
    private static final int FNV_OFFSET_BASIS = 0x811c9dc5;
    private static final int FNV_PRIME = 0x01000193;

    private final TopicManager topics;
    private final ConcurrentHashMap<String, RoundRobinCounter> counters =
            new ConcurrentHashMap<>();

    public PartitionRouter(TopicManager topics) {
        if (topics == null) {
            throw new IllegalArgumentException("topics must not be null");
        }
        this.topics = topics;
    }

    /**
     * Routes a non-null key by 32-bit FNV-1a; null keys use per-topic round robin.
     * An empty key is hashed normally.
     */
    public TopicPartition route(String topicName, byte[] key) {
        TopicMetadata metadata = topics.getTopicMetadata(topicName);
        int partitionId = key == null
                ? nextPartition(topicName, metadata.partitionCount())
                : Math.floorMod(hash(key), metadata.partitionCount());
        return new TopicPartition(topicName, partitionId);
    }

    /** Selects the requested partition, ignoring the key and automatic routing. */
    public TopicPartition route(String topicName, byte[] key, int partitionId) {
        if (partitionId < 0) {
            throw new IllegalArgumentException("partitionId must be non-negative");
        }
        TopicMetadata metadata = topics.getTopicMetadata(topicName);
        if (partitionId >= metadata.partitionCount()) {
            throw new IllegalArgumentException("Unknown partition: "
                    + new TopicPartition(topicName, partitionId));
        }
        return new TopicPartition(topicName, partitionId);
    }

    private int nextPartition(String topicName, int partitionCount) {
        RoundRobinCounter counter = counters.compute(topicName, (name, existing) ->
                existing == null || existing.partitionCount != partitionCount
                        ? new RoundRobinCounter(partitionCount)
                        : existing);
        return counter.next();
    }

    private static int hash(byte[] key) {
        int hash = FNV_OFFSET_BASIS;
        for (byte value : key) {
            hash ^= value & 0xff;
            hash *= FNV_PRIME;
        }
        return hash;
    }

    private static final class RoundRobinCounter {
        private final int partitionCount;
        private final AtomicInteger next = new AtomicInteger();

        private RoundRobinCounter(int partitionCount) {
            this.partitionCount = partitionCount;
        }

        private int next() {
            return next.getAndUpdate(current ->
                    current == partitionCount - 1 ? 0 : current + 1);
        }
    }
}
