package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class TopicManagerTest {
    @TempDir
    Path directory;

    @Test
    void recoversIndependentPartitions() {
        try (TopicManager manager = new TopicManager(directory)) {
            assertEquals(new TopicMetadata("orders", 2),
                    manager.createTopic("orders", 2));
            manager.createTopic("payments", 1);
            assertEquals(List.of("orders", "payments"), manager.listTopics());

            PartitionLog orders0 = manager.getPartition("orders", 0);
            PartitionLog orders1 = manager.getPartition(new TopicPartition("orders", 1));
            PartitionLog payments0 = manager.getPartition("payments", 0);
            assertEquals(0, orders0.append(new byte[]{1}));
            assertEquals(0, orders1.append(new byte[]{2}));
            assertEquals(0, payments0.append(new byte[]{3}));
            assertEquals(1, orders0.append(new byte[]{4}));
            assertArrayEquals(new byte[]{1}, orders0.read(0).orElseThrow().payload());
            assertArrayEquals(new byte[]{2}, orders1.read(0).orElseThrow().payload());
            assertArrayEquals(new byte[]{3}, payments0.read(0).orElseThrow().payload());
        }

        try (TopicManager recovered = new TopicManager(directory)) {
            assertEquals(new TopicMetadata("orders", 2),
                    recovered.getTopicMetadata("orders"));
            assertEquals(List.of("orders", "payments"), recovered.listTopics());
            PartitionLog orders0 = recovered.getPartition("orders", 0);
            assertEquals(2, orders0.nextOffset());
            assertArrayEquals(new byte[]{4}, orders0.read(1).orElseThrow().payload());
            assertEquals(1, recovered.getPartition("orders", 1).nextOffset());
            assertEquals(1, recovered.getPartition("payments", 0).nextOffset());
        }
    }

    @Test
    void rejectsInvalidTopicsAndPartitions() {
        TopicPartition first = new TopicPartition("valid.topic-1", 0);
        assertEquals(first, new TopicPartition("valid.topic-1", 0));
        assertEquals(first.hashCode(), new TopicPartition("valid.topic-1", 0).hashCode());
        assertThrows(IllegalArgumentException.class, () -> new TopicPartition("../bad", 0));
        assertThrows(IllegalArgumentException.class, () -> new TopicPartition("bad\\name", 0));
        assertThrows(IllegalArgumentException.class, () -> new TopicPartition("topic", -1));
        assertThrows(IllegalArgumentException.class, () -> new TopicMetadata("CON", 1));
        assertThrows(IllegalArgumentException.class, () -> new TopicMetadata("CON.log", 1));
        assertThrows(IllegalArgumentException.class, () -> new TopicMetadata("trailing.", 1));
        assertThrows(IllegalArgumentException.class, () -> new TopicMetadata("topic", 0));
        assertThrows(IllegalArgumentException.class,
                () -> new TopicMetadata("topic", TopicMetadata.MAX_PARTITION_COUNT + 1));

        try (TopicManager manager = new TopicManager(directory)) {
            assertThrows(IllegalArgumentException.class, () -> manager.createTopic("../escape", 1));
            assertThrows(IllegalArgumentException.class, () -> manager.createTopic("topic", 0));
            manager.createTopic("topic", 1);
            assertThrows(IllegalStateException.class, () -> manager.createTopic("topic", 1));
            assertThrows(IllegalStateException.class, () -> manager.createTopic("Topic", 1));
            assertThrows(IllegalArgumentException.class,
                    () -> manager.getTopicMetadata("unknown"));
            assertThrows(IllegalArgumentException.class,
                    () -> manager.getPartition("topic", 1));
        }
    }

    @Test
    void serializesDuplicateCreation() throws Exception {
        try (TopicManager manager = new TopicManager(directory);
             var pool = Executors.newFixedThreadPool(8)) {
            CyclicBarrier start = new CyclicBarrier(8);
            AtomicInteger created = new AtomicInteger();
            AtomicInteger duplicates = new AtomicInteger();
            List<java.util.concurrent.Future<?>> attempts = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                attempts.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    try {
                        manager.createTopic("shared", 3);
                        created.incrementAndGet();
                    } catch (IllegalStateException expected) {
                        duplicates.incrementAndGet();
                    }
                    return null;
                }));
            }
            for (var attempt : attempts) {
                attempt.get(20, TimeUnit.SECONDS);
            }
            assertEquals(1, created.get());
            assertEquals(7, duplicates.get());
            assertEquals(3, manager.getTopicMetadata("shared").partitionCount());
        }
    }

    @Test
    void locksStorageRoot() throws IOException {
        try (TopicManager owner = new TopicManager(directory)) {
            assertThrows(LogIOException.class, () -> new TopicManager(directory.resolve(".")));
            assertEquals(List.of(), owner.listTopics());
        }
        try (TopicManager next = new TopicManager(directory)) {
            next.createTopic("available", 1);
        }
    }

    @Test
    void discardsInterruptedCreation() throws IOException {
        try (TopicManager manager = new TopicManager(directory)) {
            manager.createTopic("committed", 1);
        }
        Path staging = directory.resolve(".topic-staging-interrupted");
        Files.createDirectory(staging);
        Files.writeString(staging.resolve("partial"), "not committed");

        try (TopicManager recovered = new TopicManager(directory)) {
            assertEquals(List.of("committed"), recovered.listTopics());
            assertFalse(Files.exists(staging));
        }
    }

    @Test
    void rejectsCorruptMetadata() throws IOException {
        Path metadata;
        try (TopicManager manager = new TopicManager(directory)) {
            manager.createTopic("persistent", 1);
            metadata = directory.resolve("topics").resolve("persistent").resolve("metadata.bin");
        }
        byte[] committed = Files.readAllBytes(metadata);
        Files.write(metadata, new byte[]{1, 2, 3});

        assertThrows(LogIOException.class, () -> new TopicManager(directory));
        assertArrayEquals(new byte[]{1, 2, 3}, Files.readAllBytes(metadata));
        Files.write(metadata, committed);
        try (TopicManager recovered = new TopicManager(directory)) {
            assertEquals(1, recovered.getTopicMetadata("persistent").partitionCount());
        }
    }

    @Test
    void rejectsMissingPartitionDirectory() throws IOException {
        Path partitionDirectory = directory.resolve("topics").resolve("missing-partition")
                .resolve("partitions").resolve("partition-00000");
        try (TopicManager manager = new TopicManager(directory)) {
            manager.createTopic("missing-partition", 1);
        }
        try (var entries = Files.list(partitionDirectory)) {
            for (Path entry : entries.toList()) {
                Files.delete(entry);
            }
        }
        Files.delete(partitionDirectory);

        assertThrows(LogIOException.class, () -> new TopicManager(directory));
        assertTrue(Files.isDirectory(partitionDirectory.getParent().getParent()));
        Files.createDirectory(partitionDirectory);
        try (TopicManager recovered = new TopicManager(directory)) {
            assertEquals(1, recovered.getTopicMetadata("missing-partition").partitionCount());
        }
    }

    @Test
    void retriesCreationAndCloseCleanup() {
        AtomicBoolean failInitialize = new AtomicBoolean(true);
        AtomicBoolean failClose = new AtomicBoolean(false);
        AppendIO io = new AppendIO() {
            @Override
            void initialize(LogSegment segment) throws IOException {
                if (failInitialize.get()) {
                    throw new IOException("injected initialize failure");
                }
                super.initialize(segment);
            }

            @Override
            void close(LogSegment segment) throws IOException {
                if (failClose.get()) {
                    throw new IOException("injected close failure");
                }
                super.close(segment);
            }
        };
        TopicManager manager = new TopicManager(directory, io);
        assertThrows(LogIOException.class, () -> manager.createTopic("retry", 1));
        assertEquals(List.of(), manager.listTopics());

        failInitialize.set(false);
        manager.createTopic("retry", 1);
        manager.getPartition("retry", 0).append(new byte[]{1});
        failClose.set(true);
        assertThrows(LogIOException.class, manager::close);
        assertThrows(IllegalStateException.class, manager::listTopics);
        assertThrows(LogIOException.class, () -> new TopicManager(directory));

        failClose.set(false);
        assertDoesNotThrow(manager::close);
        try (TopicManager recovered = new TopicManager(directory)) {
            assertEquals(1, recovered.getPartition("retry", 0).nextOffset());
        }
    }

    @Test
    void preservesAppendsDuringShutdown() throws Exception {
        TopicManager manager = new TopicManager(directory);
        manager.createTopic("concurrent", 1);
        int workerCount = 4;
        int recordsPerWorker = 50;
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger acknowledged = new AtomicInteger();
        try (var pool = Executors.newFixedThreadPool(workerCount)) {
            List<java.util.concurrent.Future<?>> writers = new ArrayList<>();
            for (int i = 0; i < workerCount; i++) {
                writers.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    for (int record = 0; record < recordsPerWorker; record++) {
                        try {
                            manager.getPartition("concurrent", 0)
                                    .append(new byte[]{(byte) record});
                            acknowledged.incrementAndGet();
                        } catch (IllegalStateException closed) {
                            return null;
                        }
                    }
                    return null;
                }));
            }
            start.countDown();
            manager.close();
            for (var writer : writers) {
                writer.get(20, TimeUnit.SECONDS);
            }
        }
        try (TopicManager recovered = new TopicManager(directory)) {
            assertEquals(acknowledged.get(),
                    recovered.getPartition("concurrent", 0).nextOffset());
        }
    }

    @Test
    void rejectsOperationsAfterClose() {
        TopicManager manager = new TopicManager(directory);
        manager.createTopic("closed", 1);
        manager.close();
        manager.close();
        assertThrows(IllegalStateException.class, manager::listTopics);
        assertThrows(IllegalStateException.class, () -> manager.createTopic("other", 1));
        assertThrows(IllegalStateException.class, () -> manager.getTopicMetadata("closed"));
    }

    @Test
    void externalPartitionCloseRequiresManagerShutdown() {
        TopicManager manager = new TopicManager(directory);
        manager.createTopic("external-close", 2);
        manager.getPartition("external-close", 0).close();

        assertThrows(IllegalStateException.class,
                () -> manager.getPartition("external-close", 0));
        assertThrows(IllegalStateException.class, manager::listTopics);
        assertThrows(LogIOException.class, () -> new TopicManager(directory));

        manager.close();
        try (TopicManager recovered = new TopicManager(directory)) {
            assertEquals(0, recovered.getPartition("external-close", 0).nextOffset());
        }
    }
}
