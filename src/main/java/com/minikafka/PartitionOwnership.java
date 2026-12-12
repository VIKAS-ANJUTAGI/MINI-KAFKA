package com.minikafka;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashSet;
import java.util.Set;

final class PartitionOwnership implements AutoCloseable {
    // Some systems release process locks when any descriptor for the file closes.
    // Reject a local contender before opening a second descriptor.
    private static final Set<Path> HELD = new HashSet<>();
    private final Path path;
    private final FileLock lock;
    private boolean closed;

    private PartitionOwnership(Path path, FileLock lock) {
        this.path = path;
        this.lock = lock;
    }

    static synchronized PartitionOwnership acquire(Path path) throws IOException {
        Path key = path.getParent().toRealPath().resolve(path.getFileName());
        if (!HELD.add(key)) {
            throw occupied(key, null);
        }
        try {
            FileChannel channel = FileChannel.open(key, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            try {
                FileLock lock = channel.tryLock();
                if (lock == null) {
                    throw occupied(key, null);
                }
                return new PartitionOwnership(key, lock);
            } catch (IOException | RuntimeException | Error failure) {
                try {
                    channel.close();
                } catch (IOException closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
                throw failure;
            }
        } catch (IOException | RuntimeException | Error failure) {
            HELD.remove(key);
            if (failure instanceof OverlappingFileLockException) {
                throw occupied(key, failure);
            }
            throw failure;
        }
    }

    private static LogIOException occupied(Path path, Throwable cause) {
        return new LogIOException("Partition already owned: " + path, cause);
    }

    @Override
    public void close() throws IOException {
        synchronized (PartitionOwnership.class) {
            if (closed) {
                return;
            }
            FileChannel channel = lock.channel();
            IOException failure = null;
            try {
                channel.close();
            } catch (IOException e) {
                failure = e;
            }
            if (!channel.isOpen()) {
                closed = true;
                HELD.remove(path);
            }
            if (failure != null) {
                throw failure;
            }
        }
    }
}
