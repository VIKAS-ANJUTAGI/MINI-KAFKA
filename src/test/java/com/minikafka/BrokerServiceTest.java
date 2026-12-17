package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.CountDownLatch;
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
    void producesWithExplicitKeyAndRoundRobinRouting() {
        try (BrokerService broker = new BrokerService(directory)) {
            broker.createTopic("routed", 3);
            byte[] key = {0, 1, (byte) 255};
            ProduceResult keyedFirst = broker.produce(
                    "routed", key, new byte[]{1, 2}, 10L);
            ProduceResult keyedNext = broker.produce(
                    "routed", key, new byte[]{3, 4}, 11L);
            assertEquals(keyedFirst.partition(), keyedNext.partition());
            assertEquals(0L, keyedFirst.offset());
            assertEquals(1L, keyedNext.offset());

            assertEquals(0, broker.produce("routed", null,
                    new byte[]{5}, 12L).partition().partitionId());
            assertEquals(1, broker.produce("routed", null,
                    new byte[]{6}, 13L).partition().partitionId());
            assertEquals(new TopicPartition("routed", 2),
                    broker.produce("routed", 2, new byte[]{7}, 14L).partition());

            LogRecord persisted = broker.fetchRecord(
                    "routed", keyedFirst.partition().partitionId(), 0L).orElseThrow();
            assertEquals(10L, persisted.timestamp());
            assertArrayEquals(new byte[]{1, 2}, persisted.payload());
        }
    }

    @Test
    void rejectsPayloadsAboveStorageLimitAndInvalidFetchOffsets() {
        try (BrokerService broker = new BrokerService(directory)) {
            broker.createTopic("limits", 1);
            assertThrows(IllegalArgumentException.class,
                    () -> broker.produce("limits", 0,
                            new byte[PartitionLog.DEFAULT_MAX_RECORD_SIZE], 1L));
            assertThrows(IllegalArgumentException.class,
                    () -> broker.produce("limits", 0, new byte[0], -1L));
            assertThrows(IllegalArgumentException.class,
                    () -> broker.fetchRecord("limits", 0, -1L));
            assertEquals(Optional.empty(), broker.fetchRecord("limits", 0, Long.MAX_VALUE));
            assertThrows(IllegalArgumentException.class,
                    () -> broker.fetchRecord("limits", 1, 0L));
        }
    }

    @Test
    void concurrentProducersKeepOffsetsUniqueAndConsumersReadCommittedRecords()
            throws Exception {
        try (BrokerService broker = new BrokerService(directory);
             var pool = Executors.newFixedThreadPool(8)) {
            broker.createTopic("concurrent", 1);
            int threadCount = 4;
            int perThread = 50;
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch producersDone = new CountDownLatch(threadCount);
            ConcurrentSkipListSet<Long> offsets = new ConcurrentSkipListSet<>();
            List<java.util.concurrent.Future<?>> producers = new ArrayList<>();
            List<java.util.concurrent.Future<?>> consumers = new ArrayList<>();

            for (int i = 0; i < threadCount; i++) {
                producers.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    try {
                        for (int record = 0; record < perThread; record++) {
                            offsets.add(broker.produce("concurrent", 0,
                                    new byte[]{42}, 10L).offset());
                        }
                    } finally {
                        producersDone.countDown();
                    }
                    return null;
                }));
            }

            int totalRecords = threadCount * perThread;
            for (int i = 0; i < 4; i++) {
                consumers.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    long offset = 0;
                    while (offset < totalRecords) {
                        Optional<LogRecord> found =
                                broker.fetchRecord("concurrent", 0, offset);
                        if (found.isPresent()) {
                            LogRecord record = found.orElseThrow();
                            assertEquals(offset, record.offset());
                            assertArrayEquals(new byte[]{42}, record.payload());
                            offset++;
                        } else if (producersDone.getCount() == 0) {
                            break;
                        }
                    }
                    assertEquals(totalRecords, offset);
                    return null;
                }));
            }

            start.countDown();
            for (var producer : producers) {
                producer.get(20, TimeUnit.SECONDS);
            }
            assertEquals(totalRecords, offsets.size());
            assertEquals(0L, offsets.first());
            assertEquals(totalRecords - 1L, offsets.last());
            for (var consumer : consumers) {
                consumer.get(20, TimeUnit.SECONDS);
            }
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
