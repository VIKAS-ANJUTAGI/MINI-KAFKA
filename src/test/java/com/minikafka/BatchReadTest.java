package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class BatchReadTest {
    @TempDir
    Path directory;

    @Test
    void skipsSparsePrefixWithoutConsumingTheRequestedCount() {
        try (PartitionLog log = new PartitionLog(directory.resolve("events.log"))) {
            for (int i = 0; i < 3; i++) {
                log.append(new byte[]{(byte) i});
            }
            assertEquals(List.of(2L), offsets(log.read(2, 1)));
        }
    }

    @ParameterizedTest
    @CsvSource({"100, 4, 1024", "3, 5, 1024", "2, 100, 110", "1, 2, 80"})
    void batchesMatchReferenceSlices(int interval, int recordLimit, int segmentBytes) {
        try (PartitionLog log = new PartitionLog(directory.resolve("events.log"),
                interval, 1024, segmentBytes, recordLimit)) {
            List<Long> reference = new ArrayList<>();
            for (long offset = 0; offset < 15; offset++) {
                reference.add(offset);
                log.append(new byte[]{(byte) offset});
            }
            for (int start = 0; start <= reference.size(); start++) {
                for (int count : new int[]{0, 1, 2, 4, 20}) {
                    List<Long> expected = reference.subList(start,
                            Math.min(start + count, reference.size()));
                    assertEquals(expected, offsets(log.read(start, count)),
                            "start=" + start + ", count=" + count);
                }
            }
        }
    }

    @Test
    void maximumCountReturnsOnlyAvailableRecords() {
        try (PartitionLog log = new PartitionLog(directory.resolve("events.log"))) {
            log.append(new byte[]{1});
            assertEquals(List.of(0L), offsets(log.read(0, Integer.MAX_VALUE)));
        }
    }

    @Test
    void emptyInvalidAndClosedReadsKeepTheirContract() {
        PartitionLog log = new PartitionLog(directory.resolve("events.log"));
        try (log) {
            assertEquals(List.of(), log.read(0, 1));
            assertEquals(List.of(), log.read(Long.MAX_VALUE, 1));
            assertThrows(IllegalArgumentException.class, () -> log.read(-1, 0));
            assertThrows(IllegalArgumentException.class, () -> log.read(0, -1));
        }
        assertEquals(List.of(), log.read(0, 0));
        assertThrows(IllegalStateException.class, () -> log.read(0, 1));
    }

    private static List<Long> offsets(List<LogRecord> records) {
        return records.stream().map(LogRecord::offset).toList();
    }
}
