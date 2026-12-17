package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class BrokerServiceTest {
    @TempDir
    Path directory;

    @Test
    void managesTopicsAndRoutesWithoutExposingPartitionLogs() {
        try (BrokerService broker = new BrokerService(directory)) {
            assertEquals(new TopicMetadata("orders", 2),
                    broker.createTopic("orders", 2));
            broker.createTopic("payments", 3);
            assertEquals(List.of("orders", "payments"), broker.listTopics());
            assertEquals(new TopicMetadata("orders", 2),
                    broker.getTopicMetadata("orders"));
            assertEquals(new TopicPartition("orders", 1),
                    broker.route("orders", null, 1));
            assertEquals(0, broker.route("orders", null).partitionId());
        }
    }

    @Test
    void serializesConcurrentDuplicateCreation() throws Exception {
        try (BrokerService broker = new BrokerService(directory);
             var pool = Executors.newFixedThreadPool(8)) {
            CyclicBarrier start = new CyclicBarrier(8);
            AtomicInteger created = new AtomicInteger();
            AtomicInteger duplicates = new AtomicInteger();
            List<java.util.concurrent.Future<?>> calls = new ArrayList<>();

            for (int i = 0; i < 8; i++) {
                calls.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    try {
                        broker.createTopic("shared", 2);
                        created.incrementAndGet();
                    } catch (TopicAlreadyExistsException expected) {
                        duplicates.incrementAndGet();
                    }
                    return null;
                }));
            }
            for (var call : calls) {
                call.get(20, TimeUnit.SECONDS);
            }

            assertEquals(1, created.get());
            assertEquals(7, duplicates.get());
            assertEquals(2, broker.getTopicMetadata("shared").partitionCount());
        }
    }

    @Test
    void recoversTopicsAfterRestartAndRejectsOperationsAfterClose() {
        BrokerService first = new BrokerService(directory);
        first.createTopic("durable", 4);
        first.close();
        assertThrows(IllegalStateException.class, first::listTopics);
        assertThrows(IllegalStateException.class, first::ping);

        try (BrokerService restarted = new BrokerService(directory)) {
            assertEquals(new TopicMetadata("durable", 4),
                    restarted.getTopicMetadata("durable"));
        }
    }

    @Test
    void retriesShutdownAfterPartitionCloseFailure() {
        AtomicBoolean failClose = new AtomicBoolean(false);
        AppendIO io = new AppendIO() {
            @Override
            void close(LogSegment segment) throws IOException {
                if (failClose.get()) {
                    throw new IOException("injected close failure");
                }
                super.close(segment);
            }
        };
        BrokerService broker = new BrokerService(directory, io);
        broker.createTopic("retry-close", 1);
        failClose.set(true);

        assertThrows(LogIOException.class, broker::close);
        assertThrows(IllegalStateException.class, broker::listTopics);
        assertThrows(LogIOException.class, () -> new BrokerService(directory));

        failClose.set(false);
        assertDoesNotThrow(broker::close);
        try (BrokerService restarted = new BrokerService(directory)) {
            assertEquals(1, restarted.getTopicMetadata("retry-close").partitionCount());
        }
    }

    @Test
    void failedInitializationDoesNotRetainRootOwnership() throws IOException {
        Path topics = Files.createDirectory(directory.resolve("topics"));
        Path invalidEntry = Files.createFile(topics.resolve("not-a-topic-directory"));

        assertThrows(LogIOException.class, () -> new BrokerService(directory));
        Files.delete(invalidEntry);
        try (BrokerService broker = new BrokerService(directory)) {
            assertEquals(List.of(), broker.listTopics());
        }
    }
}
