package com.minikafka;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;

/** Owns topic and routing services for one broker lifetime. */
public final class BrokerService implements AutoCloseable {
    private final TopicManager topics;
    private final PartitionRouter router;
    private final ReentrantReadWriteLock lifecycleLock = new ReentrantReadWriteLock(true);
    private final AtomicBoolean shutdownStarted = new AtomicBoolean();
    private boolean closed;

    public BrokerService(Path storageRoot) {
        this(storageRoot, new AppendIO());
    }

    BrokerService(Path storageRoot, AppendIO appendIO) {
        topics = new TopicManager(storageRoot, appendIO);
        try {
            router = new PartitionRouter(topics);
        } catch (RuntimeException | Error failure) {
            try {
                topics.close();
            } catch (RuntimeException | Error closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    public void ping() {
        withRunning(() -> null);
    }

    public TopicMetadata createTopic(String topicName, int partitionCount) {
        return withRunning(() -> topics.createTopic(topicName, partitionCount));
    }

    public List<String> listTopics() {
        return withRunning(topics::listTopics);
    }

    public TopicMetadata getTopicMetadata(String topicName) {
        return withRunning(() -> topics.getTopicMetadata(topicName));
    }

    public ProduceResult produce(
            String topicName, int partitionId, byte[] payload, long timestamp) {
        return produce(payload, timestamp,
                () -> router.route(topicName, null, partitionId));
    }

    public ProduceResult produce(
            String topicName, byte[] key, byte[] payload, long timestamp) {
        return produce(payload, timestamp,
                () -> router.route(topicName, key));
    }

    public Optional<LogRecord> fetchRecord(
            String topicName, int partitionId, long offset) {
        return withRunning(() -> {
            if (offset < 0) {
                throw new IllegalArgumentException("offset must be non-negative");
            }
            return topics.getPartition(topicName, partitionId).read(offset);
        });
    }

    public TopicPartition route(String topicName, byte[] key) {
        return withRunning(() -> router.route(topicName, key));
    }

    public TopicPartition route(String topicName, byte[] key, int partitionId) {
        return withRunning(() -> router.route(topicName, key, partitionId));
    }

    @Override
    public void close() {
        shutdownStarted.set(true);
        lifecycleLock.writeLock().lock();
        try {
            if (closed) {
                return;
            }
            topics.close();
            closed = true;
        } finally {
            lifecycleLock.writeLock().unlock();
        }
    }

    private <T> T withRunning(Supplier<T> operation) {
        ensureRunning();
        lifecycleLock.readLock().lock();
        try {
            ensureRunning();
            return operation.get();
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    private ProduceResult produce(
            byte[] payload, long timestamp, Supplier<TopicPartition> selectPartition) {
        return withRunning(() -> {
            if (payload == null) {
                throw new IllegalArgumentException("payload must not be null");
            }
            if (payload.length > PartitionLog.DEFAULT_MAX_RECORD_SIZE
                    - PartitionLog.RECORD_HEADER_SIZE) {
                throw new IllegalArgumentException("payload exceeds storage record size limit");
            }
            if (timestamp < 0) {
                throw new IllegalArgumentException("timestamp must be non-negative");
            }
            byte[] stablePayload = Arrays.copyOf(payload, payload.length);
            TopicPartition partition = selectPartition.get();
            long offset = topics.getPartition(partition).append(stablePayload, timestamp);
            return new ProduceResult(partition, offset);
        });
    }

    private void ensureRunning() {
        if (shutdownStarted.get() || closed) {
            throw new IllegalStateException("Broker service is not running");
        }
    }
}
