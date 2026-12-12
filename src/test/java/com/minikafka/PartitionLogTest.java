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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PartitionLogTest {
    @TempDir
    Path tempDir;

    @Test
    void appendsSingleAndMultipleRecordsWithSequentialOffsets() {
        Path log = tempDir.resolve("partition.log");

        try (PartitionLog partition = new PartitionLog(log)) {
            assertEquals(0, partition.nextOffset());
            assertEquals(0, partition.append(bytes("first")));
            assertEquals(1, partition.append(bytes("second")));
            assertEquals(2, partition.append(bytes("third")));
            assertEquals(3, partition.nextOffset());
        }
    }

    @Test
    void readsSingleRecordAndBatch() {
        Path log = tempDir.resolve("partition.log");

        try (PartitionLog partition = new PartitionLog(log)) {
            partition.append(bytes("first"));
            partition.append(bytes("second"));
            partition.append(bytes("third"));

            LogRecord record = partition.read(1).orElseThrow();
            assertEquals(1, record.offset());
            assertArrayEquals(bytes("second"), record.payload());

            List<LogRecord> records = partition.read(1, 2);
            assertEquals(2, records.size());
            assertEquals(1, records.get(0).offset());
            assertArrayEquals(bytes("second"), records.get(0).payload());
            assertEquals(2, records.get(1).offset());
            assertArrayEquals(bytes("third"), records.get(1).payload());
        }
    }

    @Test
    void emptyLogAndOutOfRangeReads() {
        Path log = tempDir.resolve("partition.log");

        try (PartitionLog partition = new PartitionLog(log)) {
            assertEquals(0, partition.nextOffset());
            assertTrue(partition.read(0).isEmpty());
            assertTrue(partition.read(0, 10).isEmpty());
            assertThrows(IllegalArgumentException.class, () -> partition.read(-1));
            assertThrows(IllegalArgumentException.class, () -> partition.read(0, -1));
        }
    }

    @Test
    void recoversRecordsAndNextOffsetAfterRestart() {
        Path log = tempDir.resolve("partition.log");

        try (PartitionLog partition = new PartitionLog(log)) {
            partition.append(bytes("one"));
            partition.append(bytes("two"));
        }

        try (PartitionLog partition = new PartitionLog(log)) {
            assertEquals(2, partition.nextOffset());
            assertArrayEquals(bytes("one"), partition.read(0).orElseThrow().payload());
            assertArrayEquals(bytes("two"), partition.read(1).orElseThrow().payload());
            assertEquals(2, partition.append(bytes("three")));
        }

        try (PartitionLog partition = new PartitionLog(log)) {
            assertEquals(3, partition.nextOffset());
            assertArrayEquals(bytes("three"), partition.read(2).orElseThrow().payload());
        }
    }

    @Test
    void incompleteRecordAtRestartIsTruncated() throws IOException {
        Path log = tempDir.resolve("partition.log");
        Path segment;
        try (PartitionLog partition = new PartitionLog(log)) {
            segment = partition.segmentFiles().getFirst();
            partition.append(bytes("complete"));
        }
        byte[] partial = ByteBuffer.allocate(PartitionLog.RECORD_HEADER_SIZE + 5)
                .order(ByteOrder.BIG_ENDIAN)
                .putInt(PartitionLog.MAGIC)
                .putInt(PartitionLog.RECORD_VERSION)
                .putInt(PartitionLog.RECORD_HEADER_SIZE + 20)
                .putLong(1)
                .putLong(1)
                .putInt(20)
                .putInt(0)
                .putInt(0)
                .put(bytes("short"))
                .array();
        try (java.io.FileOutputStream out = new java.io.FileOutputStream(segment.toFile(), true)) {
            out.write(partial);
        }

        try (PartitionLog partition = new PartitionLog(log)) {
            assertEquals(1, partition.nextOffset());
            assertEquals(1, partition.append(bytes("after-tail")));
        }
    }

    @Test
    void incompleteHeaderAtRestartIsTruncated() throws IOException {
        Path log = tempDir.resolve("partition.log");
        Path segment;
        try (PartitionLog partition = new PartitionLog(log)) {
            segment = partition.segmentFiles().getFirst();
            partition.append(bytes("complete"));
        }
        try (java.io.FileOutputStream out = new java.io.FileOutputStream(segment.toFile(), true)) {
            out.write(new byte[]{1, 2});
        }

        try (PartitionLog partition = new PartitionLog(log)) {
            assertEquals(1, partition.nextOffset());
        }
    }

    @Test
    void negativeLengthIsReportedAsCorruption() throws IOException {
        Path log = tempDir.resolve("partition.log");
        Path segment;
        try (PartitionLog partition = new PartitionLog(log)) {
            segment = partition.segmentFiles().getFirst();
        }
        ByteBuffer buffer = ByteBuffer.allocate(PartitionLog.RECORD_HEADER_SIZE)
                .order(ByteOrder.BIG_ENDIAN);
        buffer.putInt(PartitionLog.MAGIC);
        buffer.putInt(PartitionLog.RECORD_VERSION);
        buffer.putInt(28);
        buffer.putLong(0);
        buffer.putLong(0);
        buffer.putInt(-1);
        buffer.putInt(0);
        buffer.putInt(0);
        Files.write(segment, buffer.array());

        try (PartitionLog partition = new PartitionLog(log)) {
            assertEquals(0, partition.nextOffset());
            assertEquals(0, Files.size(segment));
        }
    }

    @Test
    void corruptReadIsReportedIfLogIsChangedExternally() throws IOException {
        Path log = tempDir.resolve("partition.log");
        Path segment;
        try (PartitionLog partition = new PartitionLog(log)) {
            segment = partition.segmentFiles().getFirst();
            partition.append(bytes("one"));
            partition.append(bytes("two"));
        }
        byte[] disk = Files.readAllBytes(segment);
        disk[0] = 0;
        Files.write(segment, disk);

        try (PartitionLog partition = new PartitionLog(log)) {
            throw new AssertionError("Restart should reject the corrupted log");
        } catch (CorruptedLogException expected) {
            assertTrue(expected.getMessage().contains("corruption at byte"));
        }
    }

    @Test
    void nullAppendAndClosedLogAreHandledSafely() {
        Path log = tempDir.resolve("partition.log");
        PartitionLog partition = new PartitionLog(log);
        partition.close();

        assertThrows(IllegalArgumentException.class, () -> partition.append(null));
        assertThrows(IllegalStateException.class, partition::nextOffset);
    }

    @Test
    void directoryPathProducesLogIOException() {
        assertThrows(LogIOException.class, () -> new PartitionLog(tempDir));
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] concat(byte[] first, byte[] second) {
        byte[] result = new byte[first.length + second.length];
        System.arraycopy(first, 0, result, 0, first.length);
        System.arraycopy(second, 0, result, first.length, second.length);
        return result;
    }

    private static byte[] concat(byte[] first, byte[] second, byte[] third) {
        byte[] result = new byte[first.length + second.length + third.length];
        System.arraycopy(first, 0, result, 0, first.length);
        System.arraycopy(second, 0, result, first.length, second.length);
        System.arraycopy(third, 0, result, first.length + second.length, third.length);
        return result;
    }
}
