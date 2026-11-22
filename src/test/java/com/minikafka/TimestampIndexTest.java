package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TimestampIndexTest {
    @TempDir
    Path tempDir;

    @Test
    void timestampLookupHandlesBeforeBetweenAfterAndDuplicates() {
        Path log = tempDir.resolve("timestamp.log");
        try (PartitionLog partition =
                     new PartitionLog(log, 2, 1024, 1024, 100, 2)) {
            partition.append(bytes("zero"), 100);
            partition.append(bytes("one"), 100);
            partition.append(bytes("two"), 200);
            partition.append(bytes("three"), 300);

            assertEquals(0, partition.offsetForTimestamp(50).orElseThrow());
            assertEquals(0, partition.offsetForTimestamp(100).orElseThrow());
            assertEquals(3, partition.offsetForTimestamp(201).orElseThrow());
            assertEquals(3, partition.offsetForTimestamp(300).orElseThrow());
            assertTrue(partition.offsetForTimestamp(301).isEmpty());
        }
    }

    @Test
    void timestampLookupWorksAcrossSegmentBoundariesAndRestart() throws Exception {
        Path log = tempDir.resolve("boundary.log");
        try (PartitionLog partition =
                     new PartitionLog(log, 2, 1024, 80, 2, 2)) {
            partition.append(bytes("a"), 100);
            partition.append(bytes("b"), 150);
            partition.append(bytes("c"), 250);
            partition.append(bytes("d"), 350);
        }

        try (PartitionLog partition =
                     new PartitionLog(log, 2, 1024, 80, 2, 2)) {
            assertEquals(2, partition.offsetForTimestamp(200).orElseThrow());
            assertEquals(3, partition.offsetForTimestamp(350).orElseThrow());
            assertTrue(partition.offsetForTimestamp(351).isEmpty());
            assertEquals(4, partition.nextOffset());
            assertArrayEquals(bytes("d"), partition.read(3).orElseThrow().payload());
        }
    }

    @Test
    void missingAndCorruptedTimestampIndexesAreRebuilt() throws Exception {
        Path log = tempDir.resolve("rebuild.log");
        try (PartitionLog partition =
                     new PartitionLog(log, 2, 1024, 80, 2, 2)) {
            partition.append(bytes("a"), 10);
            partition.append(bytes("b"), 20);
            partition.append(bytes("c"), 30);
        }

        try (java.util.stream.Stream<Path> files =
                     Files.list(log.toAbsolutePath().getParent())) {
            files.filter(path -> path.getFileName().toString()
                            .startsWith("rebuild-"))
                    .filter(path -> path.getFileName().toString()
                            .endsWith(".timestamp.index"))
                    .forEach(path -> {
                        try {
                            Files.write(path, new byte[]{1, 2, 3});
                        } catch (java.io.IOException e) {
                            throw new RuntimeException(e);
                        }
                    });
        }

        try (PartitionLog partition =
                     new PartitionLog(log, 2, 1024, 80, 2, 2)) {
            assertEquals(1, partition.offsetForTimestamp(20).orElseThrow());
            assertEquals(3, partition.nextOffset());
        }
    }

    @Test
    void emptyPartitionTimestampLookupIsEmpty() {
        Path log = tempDir.resolve("empty-timestamp.log");
        try (PartitionLog partition =
                     new PartitionLog(log, 2, 1024, 1024, 100, 2)) {
            assertTrue(partition.offsetForTimestamp(0).isEmpty());
        }
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
