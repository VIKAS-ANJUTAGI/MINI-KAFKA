package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;

import static org.junit.jupiter.api.Assertions.*;

class PartitionRouterTest {
    @TempDir
    Path directory;

    @Test
    void explicitPartitionOverridesAutomaticSelection() {
        try (TopicManager topics = new TopicManager(directory)) {
            topics.createTopic("events", 3);
            PartitionRouter router = new PartitionRouter(topics);

            assertEquals(0, router.route("events", null).partitionId());
            assertEquals(2, router.route("events", new byte[]{1, 2}, 2).partitionId());
            assertEquals(1, router.route("events", null).partitionId());
        }
    }

    @Test
    void keyRoutingIsStableAndEmptyKeysRemainKeyedAcrossRestart() {
        TopicPartition first;
        TopicPartition empty;
        try (TopicManager topics = new TopicManager(directory)) {
            topics.createTopic("stable", 7);
            PartitionRouter router = new PartitionRouter(topics);
            first = router.route("stable", new byte[]{0, 1, 2, (byte) 255});
            empty = router.route("stable", new byte[0]);
            assertEquals(2, first.partitionId());
            assertEquals(5, empty.partitionId());
            assertEquals(first, router.route("stable", new byte[]{0, 1, 2, (byte) 255}));
            assertEquals(empty, router.route("stable", new byte[0]));
        }

        try (TopicManager topics = new TopicManager(directory)) {
            PartitionRouter restarted = new PartitionRouter(topics);
            assertEquals(first, restarted.route("stable", new byte[]{0, 1, 2, (byte) 255}));
            assertEquals(empty, restarted.route("stable", new byte[0]));
            assertEquals(0, restarted.route("stable", null).partitionId());
        }
    }

    @Test
    void roundRobinCountersAreIndependentPerTopic() {
        try (TopicManager topics = new TopicManager(directory)) {
            topics.createTopic("first", 3);
            topics.createTopic("second", 2);
            PartitionRouter router = new PartitionRouter(topics);

            assertEquals(0, router.route("first", null).partitionId());
            assertEquals(0, router.route("second", null).partitionId());
            assertEquals(1, router.route("first", null).partitionId());
            assertEquals(1, router.route("second", null).partitionId());
            assertEquals(2, router.route("first", null).partitionId());
            assertEquals(0, router.route("second", null).partitionId());
        }
    }

    @Test
    void concurrentRoundRobinSelectionDistributesEvenly() throws Exception {
        try (TopicManager topics = new TopicManager(directory);
             var pool = Executors.newFixedThreadPool(8)) {
            topics.createTopic("parallel", 4);
            PartitionRouter router = new PartitionRouter(topics);
            int callsPerThread = 500;
            CountDownLatch start = new CountDownLatch(1);
            AtomicIntegerArray counts = new AtomicIntegerArray(4);
            List<java.util.concurrent.Future<?>> calls = new ArrayList<>();

            for (int i = 0; i < 8; i++) {
                calls.add(pool.submit(() -> {
                    assertTrue(start.await(10, TimeUnit.SECONDS));
                    for (int call = 0; call < callsPerThread; call++) {
                        counts.incrementAndGet(router.route("parallel", null).partitionId());
                    }
                    return null;
                }));
            }
            start.countDown();
            for (var call : calls) {
                call.get(20, TimeUnit.SECONDS);
            }

            for (int partition = 0; partition < 4; partition++) {
                assertEquals(1_000, counts.get(partition));
            }
        }
    }

    @Test
    void selectedPartitionsKeepTheirOwnMessageStorage() {
        try (TopicManager topics = new TopicManager(directory)) {
            topics.createTopic("orders", 3);
            topics.createTopic("payments", 3);
            PartitionRouter router = new PartitionRouter(topics);
            TopicPartition orderPartition = router.route("orders", new byte[]{1}, 1);
            TopicPartition paymentPartition = router.route("payments", new byte[]{1}, 1);

            topics.getPartition(orderPartition).append(new byte[]{10});
            topics.getPartition(paymentPartition).append(new byte[]{20});

            assertArrayEquals(new byte[]{10},
                    topics.getPartition(orderPartition).read(0).orElseThrow().payload());
            assertArrayEquals(new byte[]{20},
                    topics.getPartition(paymentPartition).read(0).orElseThrow().payload());
            assertEquals(0, topics.getPartition("orders", 0).nextOffset());
        }
    }

    @Test
    void rejectsUnknownTopicsInvalidPartitionsAndClosedManagers() {
        TopicManager topics = new TopicManager(directory);
        topics.createTopic("valid", 2);
        PartitionRouter router = new PartitionRouter(topics);

        assertThrows(IllegalArgumentException.class, () -> router.route("unknown", null));
        assertThrows(IllegalArgumentException.class, () -> router.route("valid", null, -1));
        assertThrows(IllegalArgumentException.class, () -> router.route("valid", null, 2));
        assertThrows(IllegalArgumentException.class, () -> topics.createTopic("invalid-count", 0));

        topics.close();
        assertThrows(IllegalStateException.class, () -> router.route("valid", null));
    }
}
