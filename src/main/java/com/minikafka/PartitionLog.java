package com.minikafka;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

public final class PartitionLog implements AutoCloseable {
    public static final int RECORD_HEADER_SIZE = 40;
    public static final int LEGACY_RECORD_HEADER_SIZE = 32;
    public static final int MAGIC = 0x4D4B5231;
    public static final int LEGACY_RECORD_VERSION = 1;
    public static final int RECORD_VERSION = 2;
    public static final int DEFAULT_INDEX_INTERVAL = 100;
    public static final int DEFAULT_TIMESTAMP_INDEX_INTERVAL = 100;
    public static final int DEFAULT_MAX_RECORD_SIZE = 1024 * 1024;
    public static final long DEFAULT_SEGMENT_SIZE = 1024 * 1024 * 1024L;
    public static final long DEFAULT_SEGMENT_RECORD_LIMIT = Long.MAX_VALUE;

    private static final String SEGMENT_PREFIX = "-";
    private static final String SEGMENT_SUFFIX = ".log";

    private final Object lock = new Object();
    private final Path logPath;
    private final Path indexPath;
    private final int indexInterval;
    private final int maxRecordSize;
    private final long segmentSize;
    private final long segmentRecordLimit;
    private final int timestampIndexInterval;
    private final List<LogSegment> segments = new ArrayList<>();
    private long nextOffset;
    private RecoveryStats lastRecovery;

    public PartitionLog(Path logPath) {
        this(logPath, DEFAULT_INDEX_INTERVAL, DEFAULT_MAX_RECORD_SIZE,
                DEFAULT_SEGMENT_SIZE, DEFAULT_SEGMENT_RECORD_LIMIT,
                DEFAULT_TIMESTAMP_INDEX_INTERVAL);
    }

    public PartitionLog(Path logPath, int indexInterval) {
        this(logPath, indexInterval, DEFAULT_MAX_RECORD_SIZE,
                DEFAULT_SEGMENT_SIZE, DEFAULT_SEGMENT_RECORD_LIMIT,
                DEFAULT_TIMESTAMP_INDEX_INTERVAL);
    }

    public PartitionLog(Path logPath, int indexInterval, int maxRecordSize) {
        this(logPath, indexInterval, maxRecordSize,
                DEFAULT_SEGMENT_SIZE, DEFAULT_SEGMENT_RECORD_LIMIT,
                DEFAULT_TIMESTAMP_INDEX_INTERVAL);
    }

    public PartitionLog(Path logPath, int indexInterval, int maxRecordSize,
                        long segmentSize, long segmentRecordLimit) {
        this(logPath, indexInterval, maxRecordSize, segmentSize,
                segmentRecordLimit, DEFAULT_TIMESTAMP_INDEX_INTERVAL);
    }

    public PartitionLog(Path logPath, int indexInterval, int maxRecordSize,
                        long segmentSize, long segmentRecordLimit,
                        int timestampIndexInterval) {
        if (logPath == null) {
            throw new IllegalArgumentException("logPath must not be null");
        }
        if (Files.exists(logPath) && Files.isDirectory(logPath)) {
            throw new LogIOException(
                    "Partition log path is a directory: " + logPath, null);
        }
        if (Files.exists(deriveIndexPath(logPath))
                && Files.isDirectory(deriveIndexPath(logPath))) {
            throw new LogIOException(
                    "Partition index path is a directory: "
                            + deriveIndexPath(logPath),
                    null);
        }
        if (indexInterval <= 0) {
            throw new IllegalArgumentException("indexInterval must be positive");
        }
        if (maxRecordSize < RECORD_HEADER_SIZE) {
            throw new IllegalArgumentException("maxRecordSize must include the record header");
        }
        if (segmentSize <= 0 || segmentRecordLimit <= 0) {
            throw new IllegalArgumentException(
                    "segmentSize and segmentRecordLimit must be positive");
        }
        if (timestampIndexInterval <= 0) {
            throw new IllegalArgumentException(
                    "timestampIndexInterval must be positive");
        }

        this.logPath = logPath;
        this.indexPath = deriveIndexPath(logPath);
        this.indexInterval = indexInterval;
        this.maxRecordSize = maxRecordSize;
        this.segmentSize = segmentSize;
        this.segmentRecordLimit = segmentRecordLimit;
        this.timestampIndexInterval = timestampIndexInterval;

        try {
            Path parent = logPath.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            recover();
        } catch (CorruptedLogException | LogIOException e) {
            closeSegments();
            throw e;
        } catch (IOException e) {
            closeSegments();
            throw new LogIOException("Unable to recover partition log: " + logPath, e);
        }
    }

    public long append(byte[] payload) {
        validatePayload(payload);
        synchronized (lock) {
            ensureOpen();
            LogSegment active = segments.get(segments.size() - 1);
            long timestamp = Math.max(
                    System.currentTimeMillis(), active.lastTimestamp());
            return appendPayload(payload, timestamp);
        }
    }

    public long append(byte[] payload, long timestamp) {
        validatePayload(payload);
        synchronized (lock) {
            ensureOpen();
            LogSegment active = segments.get(segments.size() - 1);
            if (timestamp < active.lastTimestamp()) {
                throw new IllegalArgumentException(
                        "timestamp must be greater than or equal to "
                                + active.lastTimestamp());
            }
            return appendPayload(payload, timestamp);
        }
    }

    private void validatePayload(byte[] payload) {
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        if (payload.length > maxRecordSize - RECORD_HEADER_SIZE) {
            throw new IllegalArgumentException("payload exceeds configured maximum record size");
        }
    }

    private long appendPayload(byte[] payload, long timestamp) {
            LogSegment active = segments.get(segments.size() - 1);
            if (shouldRoll(active)) {
                active.setImmutable();
                active = createSegment(nextOffset);
                segments.add(active);
            }

            long offset = nextOffset;
            long originalLength = active.fileLength();
            try {
                if (timestamp < active.lastTimestamp()) {
                    throw new IllegalArgumentException(
                            "timestamp must be greater than or equal to "
                                    + active.lastTimestamp());
                }
                byte[] encoded = encode(offset, timestamp, payload);
                active.append(encoded);
                active.sync();

                nextOffset++;
                active.incrementRecordCount();
                active.setLastTimestamp(timestamp);
                try {
                    active.index().appendEntryIfNeeded(offset, originalLength);
                } catch (RuntimeException indexFailure) {
                    throw new LogIOException(
                            "Log record appended at offset " + offset
                                    + " but sparse index update failed; restart may rebuild it",
                            indexFailure);
                }
                try {
                    active.timestampIndex().appendEntryIfNeeded(
                            active.recordCount() - 1,
                            timestamp,
                            offset,
                            originalLength);
                } catch (RuntimeException indexFailure) {
                    throw new LogIOException(
                            "Log record appended at offset " + offset
                                    + " but timestamp index update failed; restart may rebuild it",
                            indexFailure);
                }

                mirrorLegacyLog();
                if (shouldRoll(active)) {
                    active.setImmutable();
                    segments.add(createSegment(nextOffset));
                }
                return offset;
            } catch (LogIOException e) {
                throw e;
            } catch (IOException e) {
                try {
                    active.truncate(originalLength);
                } catch (IOException rollbackFailure) {
                    e.addSuppressed(rollbackFailure);
                }
                throw new LogIOException("Unable to append record at offset " + offset, e);
            }
    }

    public Optional<LogRecord> read(long offset) {
        validateReadOffset(offset);
        synchronized (lock) {
            ensureOpen();
            if (offset >= nextOffset) {
                return Optional.empty();
            }

            try {
                LogSegment segment = segmentForOffset(offset);
                OffsetPosition start = segment.index().floorRelative(offset);
                return segment.read(offset, start.position(), maxRecordSize);
            } catch (CorruptedLogException e) {
                throw e;
            } catch (IOException e) {
                throw new LogIOException("Unable to read offset " + offset, e);
            }
        }
    }

    public List<LogRecord> read(long offset, int maxCount) {
        validateReadOffset(offset);
        if (maxCount < 0) {
            throw new IllegalArgumentException("maxCount must be non-negative");
        }

        if (maxCount == 0) {
            return List.of();
        }

        synchronized (lock) {
            ensureOpen();
            if (offset >= nextOffset) {
                return List.of();
            }

            try {
                List<LogRecord> result = new ArrayList<>(maxCount);
                long end = Math.min(nextOffset, offset + (long) maxCount);
                long current = offset;
                while (current < end) {
                    LogSegment segment = segmentForOffset(current);
                    OffsetPosition start = segment.index().floorRelative(current);
                    List<LogRecord> segmentRecords =
                            segment.readRange(current, end, start.position(), maxRecordSize);
                    result.addAll(segmentRecords);
                    if (segmentRecords.isEmpty()) {
                        break;
                    }
                    current = segmentRecords.get(segmentRecords.size() - 1).offset() + 1;
                }
                return List.copyOf(result);
            } catch (CorruptedLogException e) {
                throw e;
            } catch (IOException e) {
                throw new LogIOException(
                        "Unable to read records from offset " + offset, e);
            }
        }
    }

    public java.util.OptionalLong offsetForTimestamp(long timestamp) {
        synchronized (lock) {
            ensureOpen();
            if (nextOffset == 0) {
                return java.util.OptionalLong.empty();
            }

            long earliest = -1;
            try {
                for (LogSegment segment : segments) {
                    java.util.OptionalLong result =
                            segment.offsetForTimestamp(timestamp, maxRecordSize);
                    if (result.isPresent()) {
                        long offset = result.getAsLong();
                        if (earliest < 0 || offset < earliest) {
                            earliest = offset;
                        }
                    }
                }
            } catch (CorruptedLogException e) {
                throw e;
            } catch (IOException e) {
                throw new LogIOException(
                        "Unable to find offset for timestamp " + timestamp, e);
            }
            return earliest < 0
                    ? java.util.OptionalLong.empty()
                    : java.util.OptionalLong.of(earliest);
        }
    }

    public long nextOffset() {
        synchronized (lock) {
            ensureOpen();
            return nextOffset;
        }
    }

    public Path indexPath() {
        return indexPath;
    }

    public int indexInterval() {
        return indexInterval;
    }

    public int timestampIndexInterval() {
        return timestampIndexInterval;
    }

    public int maxRecordSize() {
        return maxRecordSize;
    }

    public long segmentSize() {
        return segmentSize;
    }

    public long segmentRecordLimit() {
        return segmentRecordLimit;
    }

    public List<OffsetPosition> indexEntries() {
        synchronized (lock) {
            ensureOpen();
            List<OffsetPosition> all = new ArrayList<>();
            for (LogSegment segment : segments) {
                all.addAll(segment.index().entries());
            }
            return List.copyOf(all);
        }
    }

    public List<Path> segmentFiles() {
        synchronized (lock) {
            ensureOpen();
            List<Path> files = new ArrayList<>(segments.size());
            for (LogSegment segment : segments) {
                files.add(segment.path());
            }
            return List.copyOf(files);
        }
    }

    public long activeSegmentBaseOffset() {
        synchronized (lock) {
            ensureOpen();
            return segments.get(segments.size() - 1).baseOffset();
        }
    }

    public RecoveryStats recoveryStats() {
        synchronized (lock) {
            ensureOpen();
            return lastRecovery;
        }
    }

    @Override
    public void close() {
        synchronized (lock) {
            closeSegments();
        }
    }

    private void recover() throws IOException {
        long started = System.nanoTime();
        migrateLegacyLog();
        reconcileLegacySnapshot();

        List<Path> discovered = discoverSegments();
        long validRecords = 0;
        long invalidTails = 0;
        boolean indexRebuilt = false;
        long expectedBase = 0;
        long recoveredOffset = 0;

        for (Path segmentPath : discovered) {
            long base = parseSegmentBase(segmentPath);
            if (base != expectedBase) {
                throw new CorruptedLogException(
                        logPath + ": invalid segment ordering: expected base "
                                + expectedBase + " but found " + base);
            }

            LogSegment segment = openSegment(segmentPath, base);
            boolean active = segmentPath.equals(discovered.get(discovered.size() - 1));
            SegmentRecovery recovery;
            try {
                recovery = segment.recover(
                        recoveredOffset, active, maxRecordSize);
            } catch (RuntimeException | IOException e) {
                try {
                    segment.close();
                } catch (IOException closeFailure) {
                    e.addSuppressed(closeFailure);
                }
                throw e;
            }
            validRecords += recovery.validRecords();
            invalidTails += recovery.invalidOrIncomplete();
            recoveredOffset = recovery.nextOffset();
            if (segment.indexRebuilt()) {
                indexRebuilt = true;
            }
            segments.add(segment);
            expectedBase = recoveredOffset;
        }

        if (segments.isEmpty()) {
            LogSegment active = createSegment(0);
            segments.add(active);
        } else {
            LogSegment last = segments.get(segments.size() - 1);
            last.setActive();
        }

        nextOffset = recoveredOffset;
        lastRecovery = new RecoveryStats(
                validRecords,
                nextOffset == 0 ? -1 : nextOffset - 1,
                invalidTails,
                System.nanoTime() - started, indexRebuilt);
        mirrorLegacyLog();
    }

    private void migrateLegacyLog() throws IOException {
        Path legacy = logPath.toAbsolutePath();
        if (!Files.exists(legacy) || !Files.isRegularFile(legacy)) {
            return;
        }

        List<Path> segmentsExisting = discoverSegments();
        if (!segmentsExisting.isEmpty()) {
            return;
        }

        Path segment = segmentPath(0);
        Files.copy(legacy, segment, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }

    private void reconcileLegacySnapshot() throws IOException {
        List<Path> segmentsExisting = discoverSegments();
        if (segmentsExisting.isEmpty()) {
            return;
        }

        Path legacy = logPath.toAbsolutePath();
        if (Files.exists(legacy) && Files.isRegularFile(legacy)) {
            Path segment0 = segmentPath(0);
            if (Files.exists(segment0)
                    && !Arrays.equals(
                            Files.readAllBytes(legacy),
                            Files.readAllBytes(segment0))) {
                Files.copy(legacy, segment0,
                        java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                for (Path other : segmentsExisting) {
                    if (!other.equals(segment0)) {
                        Files.deleteIfExists(other);
                        String name = other.getFileName().toString();
                        int dot = name.lastIndexOf('.');
                        if (dot > 0) {
                            Files.deleteIfExists(
                                    other.resolveSibling(name.substring(0, dot) + ".index"));
                        }
                    }
                }
                Files.deleteIfExists(indexPathForSegment(segment0));
            }
        }

        if (Files.exists(indexPath) && Files.isRegularFile(indexPath)) {
            Path segment0 = segmentPath(0);
            Path segmentIndex = indexPathForSegment(segment0);
            if (Files.exists(segment0)) {
                Files.copy(indexPath, segmentIndex,
                        java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            }
        }
    }

    private List<Path> discoverSegments() throws IOException {
        Path directory = logPath.toAbsolutePath().getParent();
        if (directory == null) {
            directory = Path.of(".");
        }
        if (!Files.exists(directory)) {
            return List.of();
        }

        String baseName = logFileName();
        List<Path> result = new ArrayList<>();
        try (Stream<Path> entries = Files.list(directory)) {
            entries.filter(Files::isRegularFile)
                    .filter(path -> isSegmentPath(path, baseName))
                    .forEach(result::add);
        }
        result.sort(Comparator.comparing(this::parseSegmentBase));
        return result;
    }

    private boolean isSegmentPath(Path path, String baseName) {
        String name = path.getFileName().toString();
        if (!name.startsWith(baseName + SEGMENT_PREFIX)
                || !name.endsWith(SEGMENT_SUFFIX)) {
            return false;
        }
        String middle = name.substring(
                baseName.length() + SEGMENT_PREFIX.length(),
                name.length() - SEGMENT_SUFFIX.length());
        try {
            Long.parseLong(middle);
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private long parseSegmentBase(Path path) {
        String baseName = logFileName();
        String name = path.getFileName().toString();
        String middle = name.substring(
                baseName.length() + SEGMENT_PREFIX.length(),
                name.length() - SEGMENT_SUFFIX.length());
        return Long.parseLong(middle);
    }

    private String logFileName() {
        String name = logPath.getFileName().toString();
        int dot = name.lastIndexOf('.');
        return dot > 0 ? name.substring(0, dot) : name;
    }

    private Path segmentPath(long baseOffset) {
        Path directory = logPath.toAbsolutePath().getParent();
        if (directory == null) {
            directory = Path.of(".");
        }
        String name = String.format("%s-%020d.log", logFileName(), baseOffset);
        return directory.resolve(name);
    }

    private LogSegment openSegment(Path path, long baseOffset) throws IOException {
        LogSegment segment = new LogSegment(
                path, baseOffset, indexPathForSegment(path),
                indexInterval, maxRecordSize, timestampIndexInterval);
        segment.open();
        return segment;
    }

    private LogSegment createSegment(long baseOffset) {
        Path path = segmentPath(baseOffset);
        try {
            LogSegment segment = openSegment(path, baseOffset);
            segment.initializeIndex();
            return segment;
        } catch (IOException e) {
            throw new LogIOException("Unable to create segment: " + path, e);
        }
    }

    private Path indexPathForSegment(Path segmentPath) {
        String name = segmentPath.getFileName().toString();
        int dot = name.lastIndexOf('.');
        String base = dot > 0 ? name.substring(0, dot) : name;
        return segmentPath.resolveSibling(base + ".index");
    }

    private boolean shouldRoll(LogSegment active) {
        return active.fileLength() >= segmentSize
                || active.recordCount() >= segmentRecordLimit;
    }

    private LogSegment segmentForOffset(long offset) {
        LogSegment selected = segments.get(0);
        for (LogSegment segment : segments) {
            if (segment.baseOffset() <= offset) {
                selected = segment;
            } else {
                break;
            }
        }
        if (offset < selected.baseOffset()) {
            throw new IllegalStateException("No segment contains offset " + offset);
        }
        return selected;
    }

    private byte[] encode(long offset, long timestamp, byte[] payload) {
        int totalLength = RECORD_HEADER_SIZE + payload.length;
        ByteBuffer buffer = ByteBuffer.allocate(totalLength).order(ByteOrder.BIG_ENDIAN);
        buffer.putInt(MAGIC);
        buffer.putInt(RECORD_VERSION);
        buffer.putInt(totalLength);
        buffer.putLong(offset);
        buffer.putLong(timestamp);
        buffer.putInt(payload.length);
        buffer.putInt(0);
        buffer.putInt(0);
        buffer.put(payload);
        byte[] headerWithoutChecksum = new byte[RECORD_HEADER_SIZE - 4];
        System.arraycopy(buffer.array(), 0, headerWithoutChecksum, 0,
                headerWithoutChecksum.length);
        int checksum = LogChecksum.crc32c(
                headerWithoutChecksum, headerWithoutChecksum.length, payload);
        buffer.putInt(RECORD_HEADER_SIZE - 4, checksum);
        return buffer.array();
    }

    private void mirrorLegacyLog() {
        try {
            if (segments.isEmpty()) {
                return;
            }
            LogSegment active = segments.get(segments.size() - 1);
            if (active.baseOffset() == 0) {
                Files.copy(active.path(), logPath,
                        java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                if (active.index() != null) {
                    Files.copy(active.index().indexPath(), indexPath,
                            java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                }
            }
        } catch (IOException e) {
            throw new LogIOException("Unable to mirror legacy partition log: " + logPath, e);
        }
    }

    private void closeSegments() {
        for (LogSegment segment : segments) {
            try {
                segment.close();
            } catch (IOException e) {
                // Preserve the original storage exception where possible.
            }
        }
    }

    private void validateReadOffset(long offset) {
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be non-negative");
        }
    }

    private void ensureOpen() {
        if (segments.isEmpty()) {
            throw new IllegalStateException("Partition log is closed");
        }
        for (LogSegment segment : segments) {
            if (!segment.isOpen()) {
                throw new IllegalStateException("Partition log is closed");
            }
        }
    }

    private static Path deriveIndexPath(Path logPath) {
        Path fileName = logPath.getFileName();
        if (fileName == null) {
            throw new IllegalArgumentException("logPath must include a file name");
        }
        String name = fileName.toString();
        int dot = name.lastIndexOf('.');
        String baseName = dot > 0 ? name.substring(0, dot) : name;
        return logPath.resolveSibling(baseName + ".index");
    }

    public record RecoveryStats(
            long validRecords,
            long lastRecoveredOffset,
            long invalidOrIncompleteRecords,
            long durationNanos,
            boolean indexRebuilt) {
    }

    public record SegmentRecovery(
            long validRecords, long nextOffset, long invalidOrIncomplete) {
    }
}
