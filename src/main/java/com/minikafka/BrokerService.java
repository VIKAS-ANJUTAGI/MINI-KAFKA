package com.minikafka;

import java.nio.file.Path;
import java.util.List;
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

    private void ensureRunning() {
        if (shutdownStarted.get() || closed) {
            throw new IllegalStateException("Broker service is not running");
        }
    }
}
