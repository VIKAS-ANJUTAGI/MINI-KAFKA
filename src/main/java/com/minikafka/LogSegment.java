package com.minikafka;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

public final class LogSegment implements AutoCloseable {
    private final Path path;
    private final long baseOffset;
    private final Path indexPath;
    private final int indexInterval;
    private final int maxRecordSize;
    private final int timestampIndexInterval;
    private final Path timestampIndexPath;
    private final AppendIO appendIO;
    private RandomAccessFile file;
    private PartitionIndex index;
    private TimestampIndex timestampIndex;
    private long recordCount;
    private long lastTimestamp;
    private boolean immutable;

    public LogSegment(Path path, long baseOffset, Path indexPath,
                      int indexInterval, int maxRecordSize,
                      int timestampIndexInterval) {
        this(path, baseOffset, indexPath, indexInterval, maxRecordSize,
                timestampIndexInterval, new AppendIO());
    }

    LogSegment(Path path, long baseOffset, Path indexPath,
               int indexInterval, int maxRecordSize,
               int timestampIndexInterval, AppendIO appendIO) {
        this.path = path;
        this.baseOffset = baseOffset;
        this.indexPath = indexPath;
        this.indexInterval = indexInterval;
        this.maxRecordSize = maxRecordSize;
        this.timestampIndexInterval = timestampIndexInterval;
        this.timestampIndexPath = timestampIndexPath(path);
        this.appendIO = appendIO;
    }

    public void open() throws IOException {
        if (isOpen()) {
            return;
        }
        file = new RandomAccessFile(path.toFile(), "rw");
    }

    public void initializeIndex() throws IOException {
        loadIndexes();
        lastTimestamp = recordCount == 0
                ? 0
                : readLastRecordTimestamp();
    }

    private void loadIndexes() {
        index = appendIO.loadPartitionIndex(
                path, indexPath, indexInterval, maxRecordSize, baseOffset);
        timestampIndex = appendIO.loadTimestampIndex(
                path, timestampIndexPath, timestampIndexInterval,
                maxRecordSize, baseOffset);
    }

    public TimestampIndex timestampIndex() {
        if (timestampIndex == null) {
            timestampIndex = appendIO.loadTimestampIndex(
                    path, timestampIndexPath, timestampIndexInterval,
                    maxRecordSize, baseOffset);
        }
        return timestampIndex;
    }

    public Path timestampIndexPath() {
        return timestampIndexPath;
    }

    private static Path timestampIndexPath(Path segmentPath) {
        String name = segmentPath.getFileName().toString();
        int dot = name.lastIndexOf('.');
        String base = dot > 0 ? name.substring(0, dot) : name;
        return segmentPath.resolveSibling(base + ".timestamp.index");
    }

    public Path path() {
        return path;
    }

    public long baseOffset() {
        return baseOffset;
    }

    public long fileLength() {
        try {
            return file.length();
        } catch (IOException e) {
            throw new LogIOException("Unable to determine segment size: " + path, e);
        }
    }

    public long recordCount() {
        return recordCount;
    }

    public void incrementRecordCount() {
        recordCount++;
    }

    public long lastTimestamp() {
        return lastTimestamp;
    }

    public void setLastTimestamp(long timestamp) {
        lastTimestamp = timestamp;
    }

    public PartitionIndex index() {
        return index;
    }

    public boolean isOpen() {
        return file != null && file.getChannel().isOpen();
    }

    public boolean isImmutable() {
        return immutable;
    }

    public void setImmutable() {
        immutable = true;
    }

    public void setActive() {
        immutable = false;
    }

    public void append(byte[] encoded) throws IOException {
        if (immutable) {
            throw new IllegalStateException("Completed segment is immutable: " + path);
        }
        file.seek(file.length());
        file.write(encoded);
    }

    public void sync() throws IOException {
        file.getFD().sync();
    }

    public void truncate(long length) throws IOException {
        file.setLength(length);
        file.getFD().sync();
    }

    public PartitionLog.SegmentRecovery recover(
            long expectedOffset, boolean active, int maxSize) throws IOException {
        PartitionLog.SegmentRecovery recovery = scanRecords(expectedOffset, active, maxSize);
        recordCount = recovery.validRecords();
        immutable = !active;
        loadIndexes();
        return recovery;
    }

    PartitionLog.SegmentRecovery scanRecords(
            long expectedOffset, boolean active, int maxSize) throws IOException {
        long position = 0;
        long fileLength = file.length();
        long currentOffset = expectedOffset;
        long validRecords = 0;
        long previousTimestamp = Long.MIN_VALUE;
        long invalid = 0;

        while (position < fileLength) {
            RecordCodec.Frame frame;
            try {
                frame = RecordCodec.read(file, path, position, maxSize, currentOffset);
            } catch (RecordCodec.DecodeException e) {
                if (!active || e.fault == RecordCodec.Fault.CORRUPT) throw e;
                appendIO.truncate(this, position);
                invalid++;
                break;
            }
            long timestamp = frame.timestamp();
            if (timestamp < previousTimestamp) {
                throw corruption(position, "decreasing timestamp within segment");
            }
            previousTimestamp = timestamp;
            position = file.getFilePointer();
            currentOffset++;
            validRecords++;
        }

        lastTimestamp = validRecords == 0 ? 0 : previousTimestamp;
        return new PartitionLog.SegmentRecovery(
                validRecords, currentOffset, invalid);
    }

    public Optional<LogRecord> read(
            long targetOffset, long position, int maxSize) throws IOException {
        file.seek(position);
        while (true) {
            long filePosition = file.getFilePointer();
            if (filePosition >= file.length()) {
                return Optional.empty();
            }
            RecordCodec.Frame frame = RecordCodec.read(file, path, filePosition,
                    Math.min(maxSize, maxRecordSize), -1);
            if (frame.offset() == targetOffset) {
                return Optional.of(frame.toRecord());
            }
            if (frame.offset() > targetOffset) {
                return Optional.empty();
            }
        }
    }

    public List<LogRecord> readRange(
            long startOffset, long endOffset, long position,
            int maxSize) throws IOException {
        file.seek(position);
        List<LogRecord> result = new ArrayList<>();
        long endExclusive = Math.min(endOffset, baseOffset + recordCount);
        long requestedCount = endExclusive - startOffset;

        while (result.size() < requestedCount) {
            long filePosition = file.getFilePointer();
            if (filePosition >= file.length()) {
                break;
            }
            RecordCodec.Frame frame = RecordCodec.read(file, path, filePosition,
                    Math.min(maxSize, maxRecordSize), -1);
            long recordOffset = frame.offset();
            if (recordOffset >= endExclusive) {
                break;
            }
            if (recordOffset >= startOffset) {
                result.add(frame.toRecord());
            }
        }
        return result;
    }

    private long readLastRecordTimestamp() throws IOException {
        long position = 0;
        long timestamp = 0;
        while (position < file.length()) {
            timestamp = RecordCodec.read(file, path, position, maxRecordSize, -1).timestamp();
            position = file.getFilePointer();
        }
        return timestamp;
    }

    public boolean indexRebuilt() {
        return index.wasRebuilt();
    }

    public OptionalLong offsetForTimestamp(long timestamp, int maxSize) throws IOException {
        file.seek(timestampIndex == null ? 0 : timestampIndex.scanStartPosition(timestamp));
        while (file.getFilePointer() < file.length()) {
            long position = file.getFilePointer();
            RecordCodec.Frame frame = RecordCodec.read(file, path, position,
                    Math.min(maxSize, maxRecordSize), -1);
            if (frame.timestamp() >= timestamp) {
                return OptionalLong.of(frame.offset());
            }
        }
        return OptionalLong.empty();
    }

    private CorruptedLogException corruption(long position, String reason) {
        return new CorruptedLogException(
                path + ": corruption at byte " + position + ": " + reason);
    }

    @Override
    public void close() throws IOException {
        if (isOpen()) {
            file.close();
        }
    }
}
