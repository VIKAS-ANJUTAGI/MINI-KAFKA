package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.*;

class AppendDurabilityTest {
    @TempDir Path directory;

    private PartitionLog open(int recordLimit, AppendIO io) {
        return new PartitionLog(directory.resolve("events.log"), 1, 128, 4096,
                recordLimit, 1, io);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 5, 41})
    void interruptedWriteFencesOwnerUntilRecovery(int written) {
        try (PartitionLog log = open(100, new AppendIO())) {
            log.append(new byte[]{7}, 10);
        }
        AppendIO partial = new AppendIO() {
            @Override void write(LogSegment segment, byte[] frame) throws IOException {
                segment.append(Arrays.copyOf(frame, written));
                throw new IOException("interrupted write");
            }
        };
        try (PartitionLog log = open(100, partial)) {
            assertUnknownAndFenced(log);
        }
        try (PartitionLog recovered = open(100, new AppendIO())) {
            assertEquals(1, recovered.nextOffset());
            assertArrayEquals(new byte[]{7}, recovered.read(0).orElseThrow().payload());
            assertEquals(1, recovered.append(new byte[]{8}, 20));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedSyncRetainsCompleteFrameAndRecoversNextOffset(boolean forceFirst) {
        try (PartitionLog original = open(100, new AppendIO())) {
            original.append(new byte[]{7}, 10);
        }
        AppendIO failing = new AppendIO() {
            @Override void sync(LogSegment segment) throws IOException {
                if (forceFirst) super.sync(segment);
                throw new IOException("sync outcome unavailable");
            }
        };
        try (PartitionLog log = open(100, failing)) {
            assertUnknownAndFenced(log);
        }
        try (PartitionLog recovered = open(100, new AppendIO())) {
            assertEquals(2, recovered.nextOffset());
            assertArrayEquals(new byte[]{4, 5, 6}, recovered.read(1).orElseThrow().payload());
            assertEquals(1, recovered.offsetForTimestamp(50).orElseThrow());
            assertThrows(IllegalArgumentException.class, () -> recovered.append(new byte[0], 49));
            assertEquals(2, recovered.append(new byte[0], 50));
        }
    }

    private static void assertUnknownAndFenced(PartitionLog log) {
        var error = assertThrows(AppendException.class, () -> log.append(new byte[]{4, 5, 6}, 50));
        assertEquals(AppendException.Outcome.UNKNOWN, error.outcome());
        assertEquals(1, error.offset());
        assertEquals(1, log.nextOffset());
        assertThrows(LogIOException.class, () -> log.offsetForTimestamp(50));
        var retry = assertThrows(AppendException.class, () -> log.append(new byte[]{9}));
        assertEquals(AppendException.Outcome.REJECTED, retry.outcome());
    }

    @ParameterizedTest
    @ValueSource(strings = {"offset", "timestamp", "both"})
    void indexPersistenceFailureKeepsCommittedRecordsQueryable(String failure) {
        AppendIO io = new AppendIO() {
            @Override void persist(PartitionIndex index) {
                if (!failure.equals("timestamp")) throw new LogIOException("offset index", null);
                super.persist(index);
            }
            @Override void persist(TimestampIndex index) {
                if (!failure.equals("offset")) throw new LogIOException("timestamp index", null);
                super.persist(index);
            }
        };
        try (PartitionLog log = open(100, io)) {
            for (int i = 0; i < 3; i++) {
                assertEquals(i, log.append(new byte[]{(byte) i}, 10 + i));
                assertEquals(i, log.read(i).orElseThrow().payload()[0]);
                assertEquals(i, log.offsetForTimestamp(10 + i).orElseThrow());
            }
            assertTrue(log.lastMaintenanceFailure().isPresent());
            assertEquals(3, log.indexEntries().size());
            assertThrows(IllegalArgumentException.class, () -> log.append(new byte[0], 9));
        }
        try (PartitionLog recovered = open(100, new AppendIO())) {
            assertEquals(3, recovered.indexEntries().size());
            assertEquals(2, recovered.offsetForTimestamp(12).orElseThrow());
            assertEquals(3, recovered.append(new byte[]{3}, 13));
        }
    }

    private static AppendIO brokenRoll() {
        return new AppendIO() {
            @Override void initialize(LogSegment segment) throws IOException {
                if (segment.baseOffset() > 0) throw new IOException("cannot initialize rolled segment");
                super.initialize(segment);
            }
        };
    }

    @Test
    void postCommitRollFailureAcknowledgesRecordAndFencesNextWrite() {
        try (PartitionLog log = open(1, brokenRoll())) {
            assertEquals(0, log.append(new byte[]{3}, 12));
            assertTrue(log.lastMaintenanceFailure().isPresent());
            assertEquals(0, log.offsetForTimestamp(12).orElseThrow());
            assertArrayEquals(new byte[]{3}, log.read(0).orElseThrow().payload());
            var rejected = assertThrows(AppendException.class, () -> log.append(new byte[0], 13));
            assertEquals(AppendException.Outcome.REJECTED, rejected.outcome());
        }
        try (PartitionLog recovered = open(1, new AppendIO())) {
            assertEquals(1, recovered.append(new byte[]{9}, 13));
        }
    }

    @Test
    void preWriteRollFailureRejectsWithoutChangingHistory() throws IOException {
        Path original;
        try (PartitionLog log = open(100, new AppendIO())) {
            log.append(new byte[]{1}, 10);
            original = log.segmentFiles().getFirst();
        }
        byte[] bytes = Files.readAllBytes(original);
        try (PartitionLog log = open(1, brokenRoll())) {
            var rejected = assertThrows(AppendException.class, () -> log.append(new byte[0], 11));
            assertEquals(AppendException.Outcome.REJECTED, rejected.outcome());
            assertEquals(1, log.nextOffset());
            assertArrayEquals(bytes, Files.readAllBytes(original));
        }
        try (PartitionLog recovered = open(1, new AppendIO())) {
            assertEquals(1, recovered.nextOffset());
        }
    }
}
