package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.OptionalLong;
import java.util.Random;
import java.util.zip.CRC32C;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TimestampContractTest {
    @TempDir
    Path directory;

    @Test
    void earliestDuplicateSurvivesRestartAndIndexRebuild() throws IOException {
        Path path = directory.resolve("events.log");
        try (PartitionLog log = open(path, 100, 2)) {
            for (long timestamp : new long[]{10, 20, 20}) {
                log.append(new byte[0], timestamp);
            }
            assertEquals(1, log.offsetForTimestamp(20).orElseThrow());
        }
        Path index = directory.resolve("events-00000000000000000000.timestamp.index");
        Files.delete(index);
        try (PartitionLog log = open(path, 100, 2)) {
            assertTrue(Files.isRegularFile(index));
            assertEquals(1, log.offsetForTimestamp(20).orElseThrow());
        }
    }

    @ParameterizedTest
    @CsvSource({"2, 7, false", "4, 5, false", "1, 3, false", "2, 5, true"})
    void timestampQueriesMatchLinearScan(int interval, int segmentLimit, boolean allEqual) {
        Random random = new Random(941);
        long[] times = new long[31];
        long time = 10;
        try (PartitionLog log = open(directory.resolve("events.log"), segmentLimit, interval)) {
            for (int i = 0; i < times.length; i++) {
                // An equal run from offset 1 crosses several samples and segment boundaries.
                if (!allEqual && (i == 1 || i > 12)) {
                    time += 1 + random.nextInt(3);
                }
                times[i] = time;
                log.append(new byte[0], time);
            }
            for (long target = 0; target <= time + 1; target++) {
                OptionalLong expected = OptionalLong.empty();
                for (int i = 0; i < times.length; i++) {
                    if (times[i] >= target) {
                        expected = OptionalLong.of(i);
                        break;
                    }
                }
                assertEquals(expected, log.offsetForTimestamp(target), "target=" + target);
            }
        }
    }

    @Test
    void rejectsDecreasesWithinAndImmediatelyAfterRoll() {
        try (PartitionLog log = open(directory.resolve("events.log"), 2, 2)) {
            assertThrows(IllegalArgumentException.class, () -> log.append(new byte[0], -1));
            log.append(new byte[0], 50);
            assertThrows(IllegalArgumentException.class, () -> log.append(new byte[0], 49));
            log.append(new byte[0], 50);
            assertEquals(2, log.activeSegmentBaseOffset());
            assertThrows(IllegalArgumentException.class, () -> log.append(new byte[0], 49));
            assertEquals(2, log.append(new byte[0], 50));
        }
    }

    @Test
    void emptyActiveSegmentRecoversTimestampFloor() {
        Path path = directory.resolve("events.log");
        try (PartitionLog log = open(path, 1, 2)) {
            log.append(new byte[0], 70);
        }
        try (PartitionLog log = open(path, 1, 2)) {
            assertEquals(1, log.activeSegmentBaseOffset());
            assertThrows(IllegalArgumentException.class, () -> log.append(new byte[0], 69));
            assertEquals(1, log.append(new byte[0], 70));
        }
    }

    @Test
    void implicitTimestampHonorsHistoryAheadOfWallClock() {
        Path path = directory.resolve("events.log");
        try (PartitionLog log = open(path, 1, 2)) {
            log.append(new byte[0], Long.MAX_VALUE);
            log.append(new byte[0]);
            assertEquals(Long.MAX_VALUE, log.read(1).orElseThrow().timestamp());
        }
        try (PartitionLog log = open(path, 1, 2)) {
            log.append(new byte[0]);
            assertEquals(Long.MAX_VALUE, log.read(2).orElseThrow().timestamp());
        }
    }

    @Test
    void historicalSegmentBoundaryDecreasePreservesBytesAndMaximum() throws IOException {
        Path first = directory.resolve("events-00000000000000000000.log");
        Path second = directory.resolve("events-00000000000000000001.log");
        byte[] high = frame(2, 0, 80, new byte[]{1});
        byte[] low = frame(2, 1, 10, new byte[]{2});
        Files.write(first, high);
        Files.write(second, low);
        Path path = directory.resolve("events.log");
        try (PartitionLog log = open(path, 1, 2)) {
            assertEquals(List.of(80L, 10L), log.read(0, 2).stream()
                    .map(LogRecord::timestamp).toList());
            assertEquals(0, log.offsetForTimestamp(10).orElseThrow());
            assertEquals(0, log.offsetForTimestamp(80).orElseThrow());
            assertTrue(log.offsetForTimestamp(81).isEmpty());
            assertThrows(IllegalArgumentException.class, () -> log.append(new byte[0], 79));
            assertEquals(2, log.append(new byte[0], 80));
        }
        assertArrayEquals(high, Files.readAllBytes(first));
        assertArrayEquals(low, Files.readAllBytes(second));
    }

    @Test
    void migratingV2RestoresTimestampMinimumForAppends() throws IOException {
        Path path = directory.resolve("events.log");
        byte[] legacy = frame(2, 0, 200, new byte[]{1});
        Files.write(path, legacy);
        try (PartitionLog log = open(path, 1, 2)) {
            assertThrows(IllegalArgumentException.class, () -> log.append(new byte[0], 199));
            assertEquals(1, log.append(new byte[0], 200));
            assertArrayEquals(frame(2, 1, 200, new byte[0]),
                    Files.readAllBytes(log.segmentFiles().get(1)));
        }
        assertArrayEquals(legacy, Files.readAllBytes(path));
    }

    @Test
    void unsupportedWithinSegmentDecreaseFailsWithoutChangingHistory() throws IOException {
        Path path = directory.resolve("events.log");
        Path segment = directory.resolve("events-00000000000000000000.log");
        byte[] first = frame(2, 0, 80, new byte[]{1});
        byte[] second = frame(2, 1, 10, new byte[]{2});
        byte[] history = ByteBuffer.allocate(first.length + second.length)
                .put(first).put(second).array();
        Files.write(segment, history);
        assertThrows(CorruptedLogException.class, () -> open(path, 100, 2).close());
        assertArrayEquals(history, Files.readAllBytes(segment));
    }

    @Test
    void migratesV1AndReadsMixedVersionsAfterRestart() throws IOException {
        Path path = directory.resolve("events.log");
        byte[] v1 = frame(1, 0, 0, new byte[]{42});
        Files.write(path, v1);
        try (PartitionLog log = open(path, 100, 2)) {
            assertEquals(0, log.read(0).orElseThrow().timestamp());
            assertArrayEquals(new byte[]{42}, log.read(0).orElseThrow().payload());
            assertEquals(1, log.append(new byte[]{43}, 10));
            assertEquals(2, log.append(new byte[]{44}, 10));
        }
        try (PartitionLog log = open(path, 100, 2)) {
            assertEquals(0, log.offsetForTimestamp(0).orElseThrow());
            assertEquals(1, log.offsetForTimestamp(10).orElseThrow());
            assertThrows(IllegalArgumentException.class, () -> log.append(new byte[0], 9));
            assertEquals(3, log.nextOffset());
        }
        assertArrayEquals(v1, Files.readAllBytes(path));
    }

    @ParameterizedTest
    @ValueSource(strings = {"negative", "oversized", "total", "reserved", "crc"})
    void timestampLookupRejectsMalformedFrames(String damage) throws IOException {
        try (PartitionLog log = new PartitionLog(directory.resolve("events.log"), 2, 64)) {
            log.append(new byte[]{1}, 10);
            byte[] record = frame(2, 0, 10, new byte[damage.equals("oversized") ? 25 : 1]);
            ByteBuffer buffer = ByteBuffer.wrap(record);
            switch (damage) {
                case "negative" -> buffer.putInt(28, -1);
                case "total" -> buffer.putInt(8, 40);
                case "reserved" -> buffer.putInt(32, 1);
                case "oversized", "crc" -> { }
                default -> throw new AssertionError(damage);
            }
            putChecksum(record, 40);
            if (damage.equals("crc")) {
                record[36] ^= 1;
            }
            Files.write(log.segmentFiles().getFirst(), record);
            CorruptedLogException error = assertThrows(CorruptedLogException.class,
                    () -> log.offsetForTimestamp(10));
            assertTrue(error.getMessage().contains("byte 0"));
        }
    }

    private static PartitionLog open(Path path, int recordLimit, int interval) {
        return new PartitionLog(path, 2, 1024, 4096, recordLimit, interval);
    }

    private static byte[] frame(int version, long offset, long timestamp, byte[] payload) {
        int headerSize = version == 1 ? 32 : 40;
        ByteBuffer bytes = ByteBuffer.allocate(headerSize + payload.length);
        bytes.putInt(0x4D4B5231).putInt(version).putInt(bytes.capacity()).putLong(offset);
        if (version == 2) {
            bytes.putLong(timestamp);
        }
        bytes.putInt(payload.length).putInt(0).putInt(0).put(payload);
        putChecksum(bytes.array(), headerSize);
        return bytes.array();
    }

    private static void putChecksum(byte[] frame, int headerSize) {
        CRC32C crc = new CRC32C();
        crc.update(frame, 0, headerSize - 4);
        crc.update(frame, headerSize, frame.length - headerSize);
        ByteBuffer.wrap(frame).putInt(headerSize - 4, (int) crc.getValue());
    }
}
