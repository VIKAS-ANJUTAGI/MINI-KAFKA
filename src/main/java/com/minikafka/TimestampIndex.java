package com.minikafka;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

public final class TimestampIndex {
    public static final int MAGIC = 0x54494D49;
    public static final int VERSION = 1;
    public static final int HEADER_SIZE = 20;
    public static final int ENTRY_SIZE = 24;

    private final Path indexPath;
    private final int interval;
    private final long baseOffset;
    private final List<TimestampEntry> entries;
    private final boolean rebuilt;

    private TimestampIndex(Path indexPath, int interval, long baseOffset,
                           List<TimestampEntry> entries, boolean rebuilt) {
        this.indexPath = indexPath;
        this.interval = interval;
        this.baseOffset = baseOffset;
        this.entries = new ArrayList<>(entries);
        this.rebuilt = rebuilt;
    }

    public static TimestampIndex loadOrRebuild(
            Path segmentPath, Path indexPath, int interval, int maxRecordSize,
            long baseOffset) {
        return loadOrRebuild(
                segmentPath, indexPath, interval, maxRecordSize, baseOffset, new AppendIO());
    }

    static TimestampIndex loadOrRebuild(
            Path segmentPath, Path indexPath, int interval, int maxRecordSize,
            long baseOffset, AppendIO appendIO) {
        if (interval <= 0) {
            throw new IllegalArgumentException("timestampIndexInterval must be positive");
        }
        List<TimestampEntry> expected =
                scanSegment(segmentPath, interval, maxRecordSize, baseOffset);

        if (Files.exists(indexPath)) {
            try {
                byte[] bytes = Files.readAllBytes(indexPath);
                List<TimestampEntry> existing =
                        parse(indexPath, bytes, interval, baseOffset);
                if (existing.equals(expected)) {
                    return new TimestampIndex(
                            indexPath, interval, baseOffset, existing, false);
                }
            } catch (CorruptedLogException e) {
                // Corrupt indexes are rebuilt from the segment.
            } catch (IOException e) {
                throw new LogIOException(
                        "Unable to read timestamp index: " + indexPath, e);
            }
        }

        TimestampIndex rebuiltIndex =
                new TimestampIndex(indexPath, interval, baseOffset, expected, true);
        appendIO.rebuild(rebuiltIndex);
        return rebuiltIndex;
    }

    public List<TimestampEntry> entries() {
        return List.copyOf(entries);
    }

    public boolean isEmpty() {
        return entries.isEmpty();
    }

    public boolean wasRebuilt() {
        return rebuilt;
    }

    public TimestampEntry floor(long timestamp) {
        if (entries.isEmpty()) {
            return null;
        }
        int first = firstTimestampGreaterOrEqual(timestamp);
        if (first < entries.size() && entries.get(first).timestamp() == timestamp) {
            return entries.get(first);
        }
        return entries.get(Math.max(0, first - 1));
    }

    long scanStartPosition(long timestamp) {
        // An equal sample can lie in the middle of a run of duplicates.
        int first = firstTimestampGreaterOrEqual(timestamp);
        return first == 0 ? 0 : entries.get(first - 1).position();
    }

    public void appendEntryIfNeeded(long recordIndex, long timestamp,
                                    long offset, long position) {
        if (addEntryIfNeeded(recordIndex, timestamp, offset, position)) {
            try {
                write();
            } catch (RuntimeException e) {
                entries.remove(entries.size() - 1);
                throw e;
            }
        }
    }

    boolean addEntryIfNeeded(long recordIndex, long timestamp,
                                    long offset, long position) {
        if (recordIndex == 0 || recordIndex % interval == 0) {
            if (!entries.isEmpty()
                    && timestamp < entries.get(entries.size() - 1).timestamp()) {
                throw new IllegalArgumentException(
                        "timestamp index entries must be non-decreasing");
            }
            TimestampEntry entry = new TimestampEntry(timestamp, offset, position);
            entries.add(entry);
            return true;
        }
        return false;
    }

    private int firstTimestampGreaterOrEqual(long timestamp) {
        int low = 0;
        int high = entries.size();
        while (low < high) {
            int middle = (low + high) >>> 1;
            if (entries.get(middle).timestamp() >= timestamp) {
                high = middle;
            } else {
                low = middle + 1;
            }
        }
        return low;
    }

    private static List<TimestampEntry> scanSegment(
            Path segmentPath, int interval, int maxRecordSize, long baseOffset) {
        List<TimestampEntry> result = new ArrayList<>();
        try (RandomAccessFile log = new RandomAccessFile(segmentPath.toFile(), "r")) {
            long fileLength = log.length();
            long position = 0;
            long offset = baseOffset;
            long recordIndex = 0;

            while (position < fileLength) {
                RecordCodec.Frame frame = RecordCodec.read(log, segmentPath, position, maxRecordSize, offset);
                if (recordIndex == 0 || recordIndex % interval == 0) {
                    result.add(new TimestampEntry(frame.timestamp(), offset, position));
                }
                position = log.getFilePointer();
                offset++;
                recordIndex++;
            }
        } catch (CorruptedLogException e) {
            throw e;
        } catch (IOException e) {
            throw new LogIOException(
                    "Unable to rebuild timestamp index: " + segmentPath, e);
        }
        return result;
    }

    private static List<TimestampEntry> parse(
            Path indexPath, byte[] bytes, int interval, long baseOffset) {
        if (bytes.length < HEADER_SIZE) {
            throw new CorruptedLogException("Truncated timestamp index: " + indexPath);
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        int magic = buffer.getInt();
        int version = buffer.getInt();
        int storedInterval = buffer.getInt();
        long entryCount = buffer.getLong();
        if (magic != MAGIC) {
            throw new CorruptedLogException("Invalid timestamp index magic");
        }
        if (version != VERSION) {
            throw new CorruptedLogException("Incompatible timestamp index version");
        }
        if (storedInterval != interval) {
            throw new CorruptedLogException("Timestamp index interval mismatch");
        }
        if (entryCount < 0 || entryCount > Integer.MAX_VALUE
                || bytes.length != HEADER_SIZE + entryCount * ENTRY_SIZE) {
            throw new CorruptedLogException("Truncated timestamp index");
        }

        List<TimestampEntry> entries = new ArrayList<>((int) entryCount);
        TimestampEntry previous = null;
        for (int i = 0; i < entryCount; i++) {
            long timestamp = buffer.getLong();
            long offset = buffer.getLong();
            long position = buffer.getLong();
            if (offset < baseOffset || position < 0) {
                throw new CorruptedLogException("Invalid timestamp index entry");
            }
            if (previous != null && offset <= previous.offset()) {
                throw new CorruptedLogException(
                        "Duplicate or out-of-order timestamp index entry");
            }
            if (previous != null && timestamp < previous.timestamp()) {
                throw new CorruptedLogException(
                        "Out-of-order timestamp index entries");
            }
            TimestampEntry entry = new TimestampEntry(timestamp, offset, position);
            entries.add(entry);
            previous = entry;
        }
        return entries;
    }

    void write() {
        Path temp = null;
        IOException failure = null;
        try {
            Path parent = indexPath.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            temp = Files.createTempFile(parent,
                    indexPath.getFileName().toString() + ".tmp", ".tmp");
            try (FileChannel channel = FileChannel.open(
                    temp, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buffer = ByteBuffer.allocate(
                        HEADER_SIZE + entries.size() * ENTRY_SIZE)
                        .order(ByteOrder.BIG_ENDIAN);
                buffer.putInt(MAGIC);
                buffer.putInt(VERSION);
                buffer.putInt(interval);
                buffer.putLong(entries.size());
                for (TimestampEntry entry : entries) {
                    buffer.putLong(entry.timestamp());
                    buffer.putLong(entry.offset());
                    buffer.putLong(entry.position());
                }
                buffer.flip();
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            }
            try {
                Files.move(temp, indexPath,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temp, indexPath, StandardCopyOption.REPLACE_EXISTING);
            }
            temp = null;
        } catch (IOException e) {
            failure = e;
        } finally {
            if (temp != null) {
                try {
                    Files.deleteIfExists(temp);
                } catch (IOException cleanupFailure) {
                    if (failure == null) failure = cleanupFailure;
                    else failure.addSuppressed(cleanupFailure);
                }
            }
        }
        if (failure != null) {
            throw new LogIOException(
                    "Unable to write timestamp index: " + indexPath, failure);
        }
    }
}
