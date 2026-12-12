package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

class PartitionOwnershipTest {
    @TempDir Path directory;

    @Test
    void duplicateAndSeparateJvmAreRejectedUntilClose() throws Exception {
        Path path = directory.resolve("events.log");
        try (PartitionLog owner = new PartitionLog(path)) {
            owner.append(new byte[]{7});
            assertThrows(LogIOException.class, () -> new PartitionLog(directory.resolve("events.alt")).close());
            assertEquals(17, probe(path));
        }
        assertTrue(Files.isRegularFile(directory.resolve(".events.partition.lock")));
        assertEquals(0, probe(path));
        try (PartitionLog next = new PartitionLog(path)) {
            assertEquals(1, next.nextOffset());
        }
    }

    @Test
    void equivalentDirectoryPathSharesOwnership() throws Exception {
        Path path = directory.resolve("events.log");
        Path component = Files.createDirectory(directory.resolve("alias"));
        Path alias = component.resolve("..").resolve("events.log");

        try (PartitionLog owner = new PartitionLog(path)) {
            owner.append(new byte[]{7});
            assertThrows(LogIOException.class, () -> new PartitionLog(alias));
            assertArrayEquals(new byte[]{7}, owner.read(0).orElseThrow().payload());
            assertEquals(1, owner.nextOffset());
        }
    }

    private static int probe(Path path) throws Exception {
        Process process = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), Probe.class.getName(),
                path.toString()).inheritIO().start();
        try {
            assertTrue(process.waitFor(20, TimeUnit.SECONDS));
            return process.exitValue();
        } finally {
            process.destroyForcibly();
        }
    }

    public static class Probe {
        public static void main(String[] args) {
            try (PartitionLog ignored = new PartitionLog(Path.of(args[0]))) {
                // Successful acquisition.
            } catch (LogIOException e) {
                if (!e.getMessage().contains("already owned")) throw e;
                System.exit(17);
            }
        }
    }

    @Test
    void concurrentAttemptsProduceOneOwner() throws Exception {
        Path path = directory.resolve("events.log");
        var start = new CyclicBarrier(6);
        var results = new ArrayList<Future<PartitionLog>>();
        try (var pool = Executors.newFixedThreadPool(6)) {
            for (int i = 0; i < 6; i++) {
                results.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    try {
                        return new PartitionLog(path);
                    } catch (LogIOException ex) {
                        if (!ex.getMessage().contains("already owned")) throw ex;
                        return null;
                    }
                }));
            }
            var owners = new ArrayList<PartitionLog>();
            try {
                for (var result : results) {
                    var owner = result.get(15, TimeUnit.SECONDS);
                    if (owner != null) owners.add(owner);
                }
                assertEquals(1, owners.size());
            } finally {
                owners.forEach(PartitionLog::close);
            }
        }
    }

    @Test
    void failedRecoveryReleasesOwnership() throws Exception {
        Path path = directory.resolve("events.log");
        Files.write(path, new byte[]{42});
        assertThrows(CorruptedLogException.class, () -> new PartitionLog(path).close());
        Files.delete(path);
        assertEquals(0, probe(path));
        try (PartitionLog log = new PartitionLog(path)) {
            assertEquals(0, log.nextOffset());
        }
    }
}
