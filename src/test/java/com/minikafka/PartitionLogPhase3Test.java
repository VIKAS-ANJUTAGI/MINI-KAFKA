package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PartitionLogPhase3Test {
    @TempDir
    Path tempDir;

    @Test
    void validFramedRecordSurvivesRestartAndHasRecoveryStats() {
        Path log = tempDir.resolve("phase3.log");

        try (PartitionLog partition = new PartitionLog(log, 3)) {
            assertEquals(0, partition.append(bytes("one")));
            assertEquals(1, partition.append(bytes("two")));
        }

        try (PartitionLog partition = new PartitionLog(log, 3)) {
            assertArrayEquals(bytes("two"), partition.read(1).orElseThrow().payload());
            PartitionLog.RecoveryStats stats = partition.recoveryStats();
            assertEquals(2, stats.validRecords());
            assertEquals(1, stats.lastRecoveredOffset());
            assertEquals(0, stats.invalidOrIncompleteRecords());
            assertEquals(2, partition.nextOffset());
            assertEquals(2, partition.append(bytes("three")));
        }
    }

    @Test
    void partialHeaderAndPayloadTailsAreTruncated() throws IOException {
        Path log = tempDir.resolve("tails.log");
        Path segment;
        try (PartitionLog partition = new PartitionLog(log)) {
            segment = partition.segmentFiles().getFirst();
            partition.append(bytes("valid"));
        }

        try (FileOutputStream out = new FileOutputStream(segment.toFile(), true)) {
            out.write(new byte[]{1, 2, 3, 4, 5});
        }
        try (PartitionLog partition = new PartitionLog(log)) {
            assertEquals(1, partition.nextOffset());
            assertEquals(1, partition.recoveryStats().invalidOrIncompleteRecords());
        }

        try (PartitionLog partition = new PartitionLog(log)) {
            partition.append(bytes("valid"));
        }
        ByteBuffer partial = ByteBuffer.allocate(PartitionLog.RECORD_HEADER_SIZE + 3)
                .order(ByteOrder.BIG_ENDIAN);
        partial.putInt(PartitionLog.MAGIC);
        partial.putInt(PartitionLog.RECORD_VERSION);
        partial.putInt(PartitionLog.RECORD_HEADER_SIZE + 20);
        partial.putLong(2);
        partial.putLong(2);
        partial.putInt(20);
        partial.putInt(0);
        partial.putInt(0);
        partial.put(bytes("abc"));
        try (FileOutputStream out = new FileOutputStream(segment.toFile(), true)) {
            out.write(partial.array());
        }

        try (PartitionLog partition = new PartitionLog(log)) {
            assertEquals(2, partition.nextOffset());
            assertEquals(1, partition.recoveryStats().invalidOrIncompleteRecords());
        }
    }

    @Test
    void checksumMismatchInMiddleIsReportedAndPreservesFile() throws IOException {
        Path log = tempDir.resolve("middle.log");
        Path segment;
        try (PartitionLog partition = new PartitionLog(log)) {
            segment = partition.segmentFiles().getFirst();
            partition.append(bytes("first"));
            partition.append(bytes("second"));
        }

        byte[] disk = Files.readAllBytes(segment);
        disk[36] ^= 1;
        long originalSize = disk.length;
        Files.write(segment, disk);

        CorruptedLogException error = assertThrows(
                CorruptedLogException.class,
                () -> new PartitionLog(log));
        assertTrue(error.getMessage().contains("byte 0"));
        assertTrue(error.getMessage().contains("CRC32C mismatch"));
        assertEquals(originalSize, Files.size(segment));
    }

    @Test
    void corruptedFinalChecksumIsTruncatedSafely() throws IOException {
        Path log = tempDir.resolve("final-checksum.log");
        Path segment;
        try (PartitionLog partition = new PartitionLog(log)) {
            segment = partition.segmentFiles().getFirst();
            partition.append(bytes("only"));
        }

        byte[] disk = Files.readAllBytes(segment);
        disk[36] ^= 1;
        Files.write(segment, disk);

        try (PartitionLog partition = new PartitionLog(log)) {
            assertEquals(0, partition.nextOffset());
            assertEquals(0, Files.size(segment));
        }
    }

    @Test
    void invalidHeaderInMiddleIsReported() throws IOException {
        Path log = tempDir.resolve("bad-version.log");
        Path segment;
        try (PartitionLog partition = new PartitionLog(log)) {
            segment = partition.segmentFiles().getFirst();
            partition.append(bytes("first"));
            partition.append(bytes("second"));
        }

        byte[] disk = Files.readAllBytes(segment);
        disk[4] = 99;
        disk[5] = 0;
        disk[6] = 0;
        disk[7] = 0;
        Files.write(segment, disk);

        assertThrows(CorruptedLogException.class, () -> new PartitionLog(log));
        assertTrue(Files.size(segment) > 0);
    }

    @Test
    void maximumRecordSizeIsDefensivelyEnforced() {
        Path log = tempDir.resolve("limit.log");
        try (PartitionLog partition = new PartitionLog(log, 10, 64)) {
            assertThrows(IllegalArgumentException.class,
                    () -> partition.append(new byte[33]));
            assertEquals(0, partition.nextOffset());
        }
    }

    @Test
    void recoveryThenAppendAndIndexedReadWork() {
        Path log = tempDir.resolve("recover-append.log");
        try (PartitionLog partition = new PartitionLog(log, 2)) {
            partition.append(bytes("zero"));
            partition.append(bytes("one"));
        }

        try (PartitionLog partition = new PartitionLog(log, 2)) {
            assertEquals(2, partition.nextOffset());
            assertEquals(2, partition.append(bytes("two")));
            assertArrayEquals(bytes("two"), partition.read(2).orElseThrow().payload());
            assertEquals(2, partition.indexEntries().size());
        }
    }

    @Test
    void concurrentAppendersReceiveUniqueSequentialOffsets() throws Exception {
        Path log = tempDir.resolve("concurrent.log");
        try (PartitionLog partition = new PartitionLog(log, 5)) {
            ExecutorService executor = Executors.newFixedThreadPool(8);
            Set<Long> offsets = ConcurrentHashMap.newKeySet();
            for (int i = 0; i < 40; i++) {
                int value = i;
                executor.submit(() -> offsets.add(
                        partition.append(("v" + value).getBytes(StandardCharsets.UTF_8))));
            }
            executor.shutdown();
            assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));

            assertEquals(40, offsets.size());
            assertEquals(40, partition.nextOffset());
            for (long offset = 0; offset < 40; offset++) {
                assertTrue(partition.read(offset).isPresent());
            }
        }
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
