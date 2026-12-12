package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SegmentRecoveryTest {
    @TempDir
    Path directory;

    @ParameterizedTest
    @ValueSource(strings = {"stale", "empty", "corrupt", "conflicting", "absent", "directory"})
    void numberedHistorySurvivesLegacyVariants(String variant) throws IOException {
        Path log = directory.resolve("events.log");
        List<Path> segments;
        byte[] firstRecord;
        try (PartitionLog partition = new PartitionLog(log, 2, 1024, 1024, 2)) {
            partition.append(new byte[]{0}, 10);
            firstRecord = Files.readAllBytes(partition.segmentFiles().getFirst());
            for (int i = 1; i < 5; i++) {
                partition.append(new byte[]{(byte) i}, 10 + i);
            }
            segments = partition.segmentFiles();
        }
        switch (variant) {
            case "stale" -> Files.write(log, firstRecord);
            case "empty" -> Files.write(log, new byte[0]);
            case "corrupt" -> Files.write(log, new byte[]{1, 2, 3});
            case "conflicting" -> Files.write(log, legacyRecord());
            case "absent" -> Files.deleteIfExists(log);
            case "directory" -> Files.createDirectory(log);
            default -> throw new AssertionError(variant);
        }
        try (PartitionLog partition = new PartitionLog(log, 2, 1024, 1024, 2)) {
            assertEquals(5, partition.nextOffset());
            assertEquals(segments, partition.segmentFiles());
            for (int i = 0; i < 5; i++) {
                LogRecord record = partition.read(i).orElseThrow();
                assertEquals(i, record.offset());
                assertArrayEquals(new byte[]{(byte) i}, record.payload());
                assertEquals(10 + i, record.timestamp());
            }
            assertEquals(5, partition.append(new byte[]{5}, 15));
        }
    }

    @Test
    void migratesOnceWithInterruptedStagingFile() throws IOException {
        Path log = directory.resolve("events.log");
        byte[] original = legacyRecord();
        Files.write(log, original);
        Files.write(directory.resolve("events-00000000000000000000.log.123.migrating"),
                Arrays.copyOf(original, 12));
        try (PartitionLog partition = new PartitionLog(log)) {
            assertArrayEquals(original, Files.readAllBytes(partition.segmentFiles().getFirst()));
            assertArrayEquals(new byte[]{42}, partition.read(0).orElseThrow().payload());
            assertEquals(1, partition.append(new byte[]{43}, 51));
        }
        assertArrayEquals(original, Files.readAllBytes(log));
        try (PartitionLog partition = new PartitionLog(log)) {
            assertEquals(2, partition.nextOffset());
            assertArrayEquals(new byte[]{43}, partition.read(1).orElseThrow().payload());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"torn", "checksum"})
    void invalidLegacyHistoryIsNeverPublished(String damage) throws IOException {
        Path log = directory.resolve("events.log");
        byte[] original = legacyRecord();
        if (damage.equals("torn")) {
            original = Arrays.copyOf(original, original.length + 3);
        } else {
            original[original.length - 1] ^= 1;
        }
        Files.write(log, original);
        assertThrows(CorruptedLogException.class, () -> new PartitionLog(log).close());
        assertArrayEquals(original, Files.readAllBytes(log));
        assertFalse(Files.exists(directory.resolve("events-00000000000000000000.log")));
    }

    @Test
    void damagedCompletedSegmentIsPreservedBesideValidLegacy() throws IOException {
        Path log = directory.resolve("events.log");
        List<Path> segments;
        try (PartitionLog partition = new PartitionLog(log, 1, 1024, 1024, 1)) {
            partition.append(new byte[]{1}, 10);
            partition.append(new byte[]{2}, 20);
            segments = partition.segmentFiles();
        }
        Files.write(log, legacyRecord());
        Files.write(segments.getFirst(), new byte[]{99}, StandardOpenOption.APPEND);
        byte[] damaged = Files.readAllBytes(segments.getFirst());
        byte[] later = Files.readAllBytes(segments.get(1));
        assertThrows(CorruptedLogException.class, () -> new PartitionLog(log).close());
        assertArrayEquals(damaged, Files.readAllBytes(segments.getFirst()));
        assertArrayEquals(later, Files.readAllBytes(segments.get(1)));
    }

    @Test
    void appendsLeaveCompatibilityPathsAlone() throws IOException {
        Path log = directory.resolve("events.log");
        Path oldIndex = directory.resolve("events.index");
        try (PartitionLog partition = new PartitionLog(log)) {
            partition.append(new byte[]{1});
            assertFalse(Files.exists(log));
            assertFalse(Files.exists(oldIndex));
            Files.write(log, new byte[]{2});
            Files.write(oldIndex, new byte[]{3});
            partition.append(new byte[]{4});
            assertArrayEquals(new byte[]{2}, Files.readAllBytes(log));
            assertArrayEquals(new byte[]{3}, Files.readAllBytes(oldIndex));
        }
    }

    private byte[] legacyRecord() throws IOException {
        try (PartitionLog source = new PartitionLog(directory.resolve("source.log"))) {
            source.append(new byte[]{42}, 50);
            return Files.readAllBytes(source.segmentFiles().getFirst());
        }
    }
}
