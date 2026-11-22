package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PartitionSegmentTest {
    @TempDir
    Path tempDir;

    @Test
    void rollsByRecordCountAndReadsAcrossSegments() {
        Path log = tempDir.resolve("count.log");

        try (PartitionLog partition =
                     new PartitionLog(log, 2, 1024, 1024 * 1024, 2)) {
            partition.append(bytes("zero"));
            partition.append(bytes("one"));
            partition.append(bytes("two"));
            partition.append(bytes("three"));

            assertEquals(4, partition.nextOffset());
            assertEquals(3, partition.segmentFiles().size());
            assertArrayEquals(bytes("zero"), partition.read(0).orElseThrow().payload());
            assertArrayEquals(bytes("two"), partition.read(2).orElseThrow().payload());
            assertEquals(4, partition.read(0, 10).size());
        }
    }

    @Test
    void rollsBySizeAndRestartsAtNextSegmentOffset() {
        Path log = tempDir.resolve("size.log");

        try (PartitionLog partition =
                     new PartitionLog(log, 10, 1024, 80, 100)) {
            partition.append(bytes("first"));
            partition.append(bytes("second"));
            partition.append(bytes("third"));
            assertTrue(partition.segmentFiles().size() >= 2);
            assertEquals(3, partition.nextOffset());
        }

        try (PartitionLog partition =
                     new PartitionLog(log, 10, 1024, 80, 100)) {
            assertEquals(3, partition.nextOffset());
            assertArrayEquals(bytes("third"), partition.read(2).orElseThrow().payload());
            assertEquals(3, partition.append(bytes("fourth")));
        }
    }

    @Test
    void missingPerSegmentIndexIsRebuiltOnRestart() throws Exception {
        Path log = tempDir.resolve("indexes.log");
        try (PartitionLog partition =
                     new PartitionLog(log, 2, 1024, 80, 2)) {
            for (int i = 0; i < 6; i++) {
                partition.append(bytes("v" + i));
            }
        }

        try (java.util.stream.Stream<Path> files =
                     Files.list(log.toAbsolutePath().getParent())) {
            files.filter(path -> path.getFileName().toString().endsWith(".index"))
                    .filter(path -> path.getFileName().toString().startsWith("indexes-"))
                    .forEach(path -> {
                        try {
                            Files.deleteIfExists(path);
                        } catch (java.io.IOException e) {
                            throw new RuntimeException(e);
                        }
                    });
        }

        try (PartitionLog partition =
                     new PartitionLog(log, 2, 1024, 80, 2)) {
            assertEquals(6, partition.nextOffset());
            assertArrayEquals(bytes("v5"), partition.read(5).orElseThrow().payload());
            assertTrue(partition.segmentFiles().size() >= 2);
        }
    }

    @Test
    void emptyPartitionHasOneActiveSegmentAndConcurrentAppendsStayUnique() throws Exception {
        Path log = tempDir.resolve("empty.log");
        try (PartitionLog partition =
                     new PartitionLog(log, 5, 1024, 1024, 100)) {
            assertEquals(0, partition.nextOffset());
            assertEquals(1, partition.segmentFiles().size());

            ExecutorService executor = Executors.newFixedThreadPool(8);
            Set<Long> offsets = ConcurrentHashMap.newKeySet();
            for (int i = 0; i < 25; i++) {
                int value = i;
                executor.submit(() ->
                        offsets.add(partition.append(bytes("v" + value))));
            }
            executor.shutdown();
            assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));

            assertEquals(25, offsets.size());
            assertEquals(25, partition.nextOffset());
        }
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static void assertArrayEquals(byte[] expected, byte[] actual) {
        org.junit.jupiter.api.Assertions.assertArrayEquals(expected, actual);
    }
}
