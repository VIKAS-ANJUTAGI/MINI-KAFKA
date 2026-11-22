package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PartitionIndexTest {
    @TempDir
    Path tempDir;

    @Test
    void configurableIntervalCreatesSparseEntries() {
        Path log = tempDir.resolve("partition.log");

        try (PartitionLog partition = new PartitionLog(log, 3)) {
            for (int i = 0; i < 7; i++) {
                partition.append(("value-" + i).getBytes(StandardCharsets.UTF_8));
            }

            assertEquals(List.of(
                            new OffsetPosition(0, 0),
                            new OffsetPosition(3, recordPosition(partition, 3)),
                            new OffsetPosition(6, recordPosition(partition, 6))),
                    partition.indexEntries());
        }
    }

    @Test
    void readsBetweenIndexEntriesAndUsesLastOffset() {
        Path log = tempDir.resolve("partition.log");

        try (PartitionLog partition = new PartitionLog(log, 3)) {
            for (int i = 0; i < 8; i++) {
                partition.append(("v" + i).getBytes(StandardCharsets.UTF_8));
            }

            assertArrayEquals(bytes("v1"), partition.read(1).orElseThrow().payload());
            assertArrayEquals(bytes("v4"), partition.read(4).orElseThrow().payload());
            assertArrayEquals(bytes("v7"), partition.read(7).orElseThrow().payload());
            assertTrue(partition.read(8).isEmpty());
            assertEquals(2, partition.read(4, 2).size());
        }
    }

    @Test
    void emptyLogCreatesEmptyIndex() {
        Path log = tempDir.resolve("empty.log");

        try (PartitionLog partition = new PartitionLog(log, 100)) {
            assertTrue(partition.indexEntries().isEmpty());
            assertTrue(partition.read(0).isEmpty());
            assertTrue(partition.read(0, 10).isEmpty());
            assertTrue(Files.isRegularFile(partition.indexPath()));
        }
    }

    @Test
    void missingIndexIsRebuiltFromLog() throws IOException {
        Path log = tempDir.resolve("partition.log");
        try (PartitionLog partition = new PartitionLog(log, 100)) {
            for (int i = 0; i < 205; i++) {
                partition.append(("value-" + i).getBytes(StandardCharsets.UTF_8));
            }
        }

        Files.delete(tempDir.resolve("partition.index"));

        try (PartitionLog partition = new PartitionLog(log, 100)) {
            assertEquals(205, partition.nextOffset());
            assertArrayEquals(bytes("value-204"),
                    partition.read(204).orElseThrow().payload());
            assertEquals(3, partition.indexEntries().size());
            assertEquals(0, partition.indexEntries().get(0).offset());
            assertEquals(100, partition.indexEntries().get(1).offset());
            assertEquals(200, partition.indexEntries().get(2).offset());
        }
    }

    @Test
    void corruptedAndTruncatedIndexesAreRebuilt() throws IOException {
        Path log = tempDir.resolve("partition.log");
        try (PartitionLog partition = new PartitionLog(log, 5)) {
            for (int i = 0; i < 12; i++) {
                partition.append(("v" + i).getBytes(StandardCharsets.UTF_8));
            }
        }

        Path index = tempDir.resolve("partition.index");
        Files.write(index, new byte[]{1, 2, 3});
        try (PartitionLog partition = new PartitionLog(log, 5)) {
            assertArrayEquals(bytes("v11"), partition.read(11).orElseThrow().payload());
            assertEquals(3, partition.indexEntries().size());
        }

        Files.write(index, new byte[]{});
        try (PartitionLog partition = new PartitionLog(log, 5)) {
            assertEquals(12, partition.nextOffset());
            assertEquals(3, partition.indexEntries().size());
        }
    }

    @Test
    void staleIndexAndInterruptedUpdateRecoverFromLog() throws IOException {
        Path log = tempDir.resolve("partition.log");
        try (PartitionLog partition = new PartitionLog(log, 4)) {
            for (int i = 0; i < 9; i++) {
                partition.append(("v" + i).getBytes(StandardCharsets.UTF_8));
            }
        }

        Path index = tempDir.resolve("partition.index");
        Files.write(index, ByteBuffer.allocate(PartitionIndex.HEADER_SIZE)
                .order(ByteOrder.BIG_ENDIAN)
                .putInt(PartitionIndex.MAGIC)
                .putInt(PartitionIndex.VERSION)
                .putInt(4)
                .putLong(1)
                .array());

        try (PartitionLog partition = new PartitionLog(log, 4)) {
            assertEquals(9, partition.nextOffset());
            assertArrayEquals(bytes("v8"), partition.read(8).orElseThrow().payload());
            assertEquals(List.of(
                    new OffsetPosition(0, 0),
                    new OffsetPosition(4, recordPosition(partition, 4)),
                    new OffsetPosition(8, recordPosition(partition, 8))),
                    partition.indexEntries());
        }

        Files.write(log, new byte[]{});
        Files.deleteIfExists(index);
        try (PartitionLog partition = new PartitionLog(log, 4)) {
            assertEquals(0, partition.nextOffset());
            assertTrue(partition.indexEntries().isEmpty());
        }
    }

    @Test
    void incompatibleIndexVersionIsRebuilt() throws IOException {
        Path log = tempDir.resolve("partition.log");
        try (PartitionLog partition = new PartitionLog(log, 10)) {
            partition.append(bytes("one"));
            partition.append(bytes("two"));
        }

        ByteBuffer header = ByteBuffer.allocate(PartitionIndex.HEADER_SIZE)
                .order(ByteOrder.BIG_ENDIAN);
        header.putInt(PartitionIndex.MAGIC);
        header.putInt(999);
        header.putInt(10);
        header.putLong(0);
        Files.write(tempDir.resolve("partition.index"), header.array());

        try (PartitionLog partition = new PartitionLog(log, 10)) {
            assertArrayEquals(bytes("two"), partition.read(1).orElseThrow().payload());
            assertEquals(1, partition.indexEntries().size());
        }
    }

    @Test
    void indexPathDirectoryProducesIndexIOException() throws IOException {
        Path log = tempDir.resolve("partition.log");
        Files.createDirectory(tempDir.resolve("partition.index"));

        assertThrows(LogIOException.class, () -> new PartitionLog(log, 10));
    }

    @Test
    void invalidIndexIntervalIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new PartitionLog(tempDir.resolve("partition.log"), 0));
    }

    private static long recordPosition(PartitionLog partition, long targetOffset) {
        try (java.io.RandomAccessFile log =
                     new java.io.RandomAccessFile(
                             tempLogPath(partition).toFile(), "r")) {
            long position = 0;
            for (long offset = 0; offset < targetOffset; offset++) {
                log.seek(position);
                log.readInt();
                log.readInt();
                int length = log.readInt();
                position += (long) length;
            }
            return position;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static Path tempLogPath(PartitionLog partition) {
        Path index = partition.indexPath();
        String name = index.getFileName().toString();
        String base = name.substring(0, name.lastIndexOf('.'));
        return index.resolveSibling(base + ".log");
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
