package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class StorageLifecycleTest {
    @TempDir Path directory;

    private Path logPath() {
        return directory.resolve("events.log");
    }

    private PartitionLog open(AppendIO io) {
        return new PartitionLog(logPath(), 1, 128, 4096, 100, 1, io);
    }

    @Test
    void failedSegmentCleanupRetainsOwnershipAndCanBeRetried() {
        AtomicBoolean failClose = new AtomicBoolean(true);
        AppendIO io = new AppendIO() {
            @Override void close(LogSegment segment) throws IOException {
                if (failClose.get()) {
                    throw new IOException("injected close failure");
                }
                super.close(segment);
            }
        };
        PartitionLog log = new PartitionLog(logPath(), 1, 128, 4096, 1, 1, io);
        log.append(new byte[]{1}, 10);
        log.append(new byte[]{2}, 11);

        LogIOException closeFailure =
                assertThrows(LogIOException.class, log::close);
        assertTrue(closeFailure.getCause().getMessage().contains("injected close failure"));
        assertTrue(closeFailure.getCause().getSuppressed().length > 0);
        assertThrows(IllegalStateException.class, log::nextOffset);
        assertThrows(LogIOException.class, () -> new PartitionLog(logPath()));

        failClose.set(false);
        assertDoesNotThrow(log::close);
        assertDoesNotThrow(log::close);
        try (PartitionLog reopened = new PartitionLog(logPath())) {
            assertEquals(2, reopened.nextOffset());
        }
    }

    @Test
    void constructorInitializationFailureReleasesOwnership() {
        AppendIO failInitialization = new AppendIO() {
            @Override void initialize(LogSegment segment) throws IOException {
                throw new IOException("injected initialization failure");
            }
        };
        assertThrows(LogIOException.class, () -> open(failInitialization));
        try (PartitionLog reopened = new PartitionLog(logPath())) {
            assertEquals(0, reopened.nextOffset());
        }
    }

    @Test
    void failedTailTruncationPreservesDataAndReleasesOwnership() throws IOException {
        Path segment;
        try (PartitionLog original = new PartitionLog(logPath())) {
            original.append(new byte[]{7}, 10);
            segment = original.segmentFiles().getFirst();
        }
        Files.write(segment, new byte[]{1, 2, 3}, StandardOpenOption.APPEND);
        byte[] damaged = Files.readAllBytes(segment);
        AppendIO failTruncate = new AppendIO() {
            @Override void truncate(LogSegment logSegment, long length) throws IOException {
                throw new IOException("injected truncation failure");
            }
        };

        assertThrows(LogIOException.class, () -> open(failTruncate));
        assertArrayEquals(damaged, Files.readAllBytes(segment));
        try (PartitionLog recovered = new PartitionLog(logPath())) {
            assertEquals(1, recovered.nextOffset());
            assertArrayEquals(new byte[]{7}, recovered.read(0).orElseThrow().payload());
            assertEquals(1, recovered.append(new byte[]{8}, 11));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"offset", "timestamp"})
    void failedIndexRebuildPreservesLogAndReleasesOwnership(String indexType)
            throws IOException {
        Path segment;
        try (PartitionLog original = new PartitionLog(logPath())) {
            original.append(new byte[]{7}, 10);
            segment = original.segmentFiles().getFirst();
        }
        byte[] committed = Files.readAllBytes(segment);
        Files.delete(logPath().resolveSibling("events-00000000000000000000.index"));
        Files.delete(logPath().resolveSibling(
                "events-00000000000000000000.timestamp.index"));
        AppendIO failRebuild = new AppendIO() {
            @Override void rebuild(PartitionIndex index) {
                if (indexType.equals("offset")) {
                    throw new LogIOException("injected offset-index rebuild failure", null);
                }
                super.rebuild(index);
            }

            @Override void rebuild(TimestampIndex index) {
                if (indexType.equals("timestamp")) {
                    throw new LogIOException("injected timestamp-index rebuild failure", null);
                }
                super.rebuild(index);
            }
        };

        assertThrows(LogIOException.class, () -> open(failRebuild));
        assertArrayEquals(committed, Files.readAllBytes(segment));
        try (PartitionLog recovered = new PartitionLog(logPath())) {
            assertEquals(1, recovered.nextOffset());
            assertArrayEquals(new byte[]{7}, recovered.read(0).orElseThrow().payload());
        }
    }

    @Test
    void appendAndCloseSerializeResourceAccess() throws Exception {
        CountDownLatch insideSync = new CountDownLatch(1);
        CountDownLatch continueSync = new CountDownLatch(1);
        AppendIO blocking = new AppendIO() {
            @Override void sync(LogSegment segment) throws IOException {
                insideSync.countDown();
                try {
                    if (!continueSync.await(10, TimeUnit.SECONDS)) {
                        throw new IOException("timed out waiting to continue sync");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("sync interrupted", e);
                }
                super.sync(segment);
            }
        };
        PartitionLog log = open(blocking);
        var executor = Executors.newFixedThreadPool(3);
        try {
            var append = executor.submit(() -> log.append(new byte[]{1}, 10));
            assertTrue(insideSync.await(10, TimeUnit.SECONDS));
            var read = executor.submit(() -> {
                try {
                    return log.read(0).isPresent();
                } catch (IllegalStateException closed) {
                    return false;
                }
            });
            var close = executor.submit(log::close);
            continueSync.countDown();

            assertEquals(0, append.get(10, TimeUnit.SECONDS));
            assertDoesNotThrow(() -> read.get(10, TimeUnit.SECONDS));
            assertDoesNotThrow(() -> close.get(10, TimeUnit.SECONDS));
            assertThrows(IllegalStateException.class, log::nextOffset);
        } finally {
            continueSync.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void zeroCountReadRemainsNoOpAfterClose() {
        PartitionLog log = new PartitionLog(logPath());
        log.close();
        assertEquals(0, log.read(0, 0).size());
        assertThrows(IllegalStateException.class, () -> log.read(0));
    }
}
