package com.minikafka;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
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
    private final List<LogSegment> openSegments = new ArrayList<>();
    private final AppendIO appendIO;
    private PartitionOwnership ownership;
    private boolean closing;
    private boolean closed;
    private Throwable writeFailure;
    private boolean readsRequireRecovery;
    private LogIOException maintenanceFailure;
    private long nextOffset;
    private long maxTimestamp;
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
        this(logPath, indexInterval, maxRecordSize, segmentSize, segmentRecordLimit,
                timestampIndexInterval, new AppendIO());
    }

    PartitionLog(Path logPath, int indexInterval, int maxRecordSize,
                 long segmentSize, long segmentRecordLimit, int timestampIndexInterval,
                 AppendIO appendIO) {
        this.appendIO = java.util.Objects.requireNonNull(appendIO);
        if (logPath == null) {
            throw new IllegalArgumentException("logPath must not be null");
        }
        if (logPath.getFileName() == null) {
            throw new LogIOException(
                    "Partition log path must include a file name: " + logPath, null);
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
            Path lockPath = parent.resolve("." + logFileName() + ".partition.lock");
            ownership = PartitionOwnership.acquire(lockPath);
            recover();
            this.indexPath = segments.getFirst().index().indexPath();
        } catch (RuntimeException | Error e) {
            closeAfterFailure(e);
            throw e;
        } catch (IOException e) {
            closeAfterFailure(e);
            throw new LogIOException("Unable to recover partition log: " + logPath, e);
        }
    }

    public long append(byte[] payload) {
        validatePayload(payload);
        synchronized (lock) {
            ensureWritable();
            long timestamp = Math.max(System.currentTimeMillis(), maxTimestamp);
            return appendPayload(payload, timestamp);
        }
    }

    public long append(byte[] payload, long timestamp) {
        validatePayload(payload);
        synchronized (lock) {
            ensureWritable();
            if (timestamp < maxTimestamp) {
                throw new IllegalArgumentException(
                        "timestamp must be greater than or equal to " + maxTimestamp);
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
        long offset = nextOffset;
        LogSegment active = segments.getLast();
        byte[] frame = RecordCodec.encode(offset, timestamp, payload, maxRecordSize);
        long position;
        try {
            if (shouldRoll(active)) {
                active = roll(active);
            }
            position = active.fileLength();
        } catch (RuntimeException failure) {
            writeFailure = failure;
            throw new AppendException(AppendException.Outcome.REJECTED, offset,
                    "Unable to prepare segment for offset " + offset, failure);
        }
        try {
            appendIO.write(active, frame);
            appendIO.sync(active);
        } catch (IOException | RuntimeException failure) {
            // The OS may already have accepted a prefix or the entire record.
            // Recovery under exclusive ownership decides what reached disk.
            readsRequireRecovery = true;
            writeFailure = failure;
            throw new AppendException(AppendException.Outcome.UNKNOWN, offset,
                    "Commit unknown at offset " + offset + "; close and recover", failure);
        }

        nextOffset++;
        maxTimestamp = timestamp;
        active.incrementRecordCount();
        active.setLastTimestamp(timestamp);
        try {
            updateIndexes(active, offset, timestamp, position);
        } catch (RuntimeException failure) {
            // A failure applying an in-memory entry can make live lookups unreliable.
            readsRequireRecovery = true;
            writeFailure = failure;
            reportMaintenanceFailure("in-memory index update", offset, failure);
            return offset;
        }

        if (position >= segmentSize - frame.length || active.recordCount() >= segmentRecordLimit) {
            try {
                roll(active);
            } catch (RuntimeException failure) {
                writeFailure = failure;
                reportMaintenanceFailure("segment roll", offset, failure);
            }
        }
        return offset;
    }

    private LogSegment roll(LogSegment previous) {
        LogSegment next = createSegment(nextOffset);
        segments.add(next);
        previous.setImmutable();
        return next;
    }

    private void updateIndexes(LogSegment segment, long offset, long timestamp, long position) {
        PartitionIndex offsets = segment.index();
        TimestampIndex times = segment.timestampIndex();
        if (offsets.addEntryIfNeeded(offset, position)) {
            try {
                appendIO.persist(offsets);
            } catch (RuntimeException failure) {
                reportMaintenanceFailure("offset index", offset, failure);
            }
        }
        if (times.addEntryIfNeeded(segment.recordCount() - 1, timestamp, offset, position)) {
            try {
                appendIO.persist(times);
            } catch (RuntimeException failure) {
                reportMaintenanceFailure("timestamp index", offset, failure);
            }
        }
    }

    private void reportMaintenanceFailure(String operation, long offset, Throwable cause) {
        maintenanceFailure = new LogIOException(
                "Committed offset " + offset + "; " + operation + " failed", cause);
    }

    /** Most recent post-commit failure during this open session. */
    public Optional<LogIOException> lastMaintenanceFailure() {
        synchronized (lock) {
            return Optional.ofNullable(maintenanceFailure);
        }
    }

    private void ensureWritable() {
        ensureOpen();
        if (writeFailure != null) {
            throw new AppendException(AppendException.Outcome.REJECTED, nextOffset,
                    "Partition requires recovery before appending", writeFailure);
        }
        if (nextOffset == Long.MAX_VALUE) {
            throw new AppendException(AppendException.Outcome.REJECTED, nextOffset,
                    "Partition offset space exhausted", null);
        }
    }

    private void ensureReadable() {
        ensureOpen();
        if (readsRequireRecovery) {
            throw new LogIOException("Partition requires recovery before reading", writeFailure);
        }
    }

    public Optional<LogRecord> read(long offset) {
        validateReadOffset(offset);
        synchronized (lock) {
            ensureReadable();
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
            ensureReadable();
            if (offset >= nextOffset) {
                return List.of();
            }

            try {
                List<LogRecord> result = new ArrayList<>();
                long end = offset + Math.min(nextOffset - offset, maxCount);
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

    public OptionalLong offsetForTimestamp(long timestamp) {
        synchronized (lock) {
            ensureReadable();
            try {
                // Offset order also works for older histories with decreasing segment boundaries.
                for (LogSegment segment : segments) {
                    OptionalLong match = segment.offsetForTimestamp(timestamp, maxRecordSize);
                    if (match.isPresent()) {
                        return match;
                    }
                }
                return OptionalLong.empty();
            } catch (IOException e) {
                throw new LogIOException(
                        "Unable to find offset for timestamp " + timestamp, e);
            }
        }
    }

    public long nextOffset() {
        synchronized (lock) {
            ensureOpen();
            return nextOffset;
        }
    }

    boolean isOpen() {
        synchronized (lock) {
            if (closing || closed || segments.isEmpty()) {
                return false;
            }
            return segments.stream().allMatch(LogSegment::isOpen);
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
            Throwable failure = null;
            closing = true;
            for (LogSegment segment : openSegments) {
                try {
                    appendIO.close(segment);
                } catch (IOException | RuntimeException e) {
                    if (failure == null) failure = e;
                    else failure.addSuppressed(e);
                }
            }

            boolean resourcesOpen = openSegments.stream().anyMatch(LogSegment::isOpen);
            if (!resourcesOpen) {
                openSegments.clear();
                segments.clear();
            } else if (failure == null) {
                failure = new IOException("Partition resources remain open: " + logPath);
            }

            if (openSegments.isEmpty() && ownership != null) {
                try {
                    ownership.close();
                    ownership = null;
                } catch (IOException | RuntimeException e) {
                    if (failure == null) failure = e;
                    else failure.addSuppressed(e);
                }
            }
            closed = openSegments.isEmpty() && ownership == null;
            if (failure != null) {
                throw new LogIOException("Unable to close partition " + logPath, failure);
            }
        }
    }

    private void recover() throws IOException {
        long started = System.nanoTime();
        List<Path> discovered = discoverSegments();
        if (discovered.isEmpty() && !Files.notExists(logPath)) {
            discovered = List.of(migrateLegacyLog());
        }
        long validRecords = 0;
        long invalidTails = 0;
        boolean indexRebuilt = false;
        long expectedBase = 0;
        long recoveredOffset = 0;

        for (Path segmentPath : discovered) {
            if (!Files.isRegularFile(segmentPath)) {
                throw new IOException("Cannot read numbered segment " + segmentPath);
            }
            long base = parseSegmentBase(segmentPath);
            if (base != expectedBase) {
                throw new CorruptedLogException(
                        logPath + ": invalid segment ordering: expected base "
                                + expectedBase + " but found " + base);
            }
            LogSegment segment = openSegment(segmentPath, base);
            segments.add(segment);
            boolean active = segmentPath.equals(discovered.get(discovered.size() - 1));
            SegmentRecovery recovery;
            try {
                recovery = segment.recover(
                        recoveredOffset, active, maxRecordSize);
                // A complete frame left by an uncertain append becomes durable before exposure.
                if (active && recovery.validRecords() > 0) segment.sync();
            } catch (RuntimeException | IOException e) {
                closeAfterFailure(segment, e);
                throw e;
            }
            maxTimestamp = Math.max(maxTimestamp, segment.lastTimestamp());
            validRecords += recovery.validRecords();
            invalidTails += recovery.invalidOrIncomplete();
            recoveredOffset = recovery.nextOffset();
            if (segment.indexRebuilt()) {
                indexRebuilt = true;
            }
            expectedBase = recoveredOffset;
        }

        if (segments.isEmpty()) {
            LogSegment active = createSegment(0);
            segments.add(active);
        }

        nextOffset = recoveredOffset;
        lastRecovery = new RecoveryStats(
                validRecords,
                nextOffset == 0 ? -1 : nextOffset - 1,
                invalidTails,
                System.nanoTime() - started, indexRebuilt);
    }

    private Path migrateLegacyLog() throws IOException {
        if (!Files.isRegularFile(logPath)) {
            throw new IOException("Cannot read legacy partition file " + logPath);
        }
        Path destination = segmentPath(0);
        Path staged = Files.createTempFile(destination.getParent(),
                destination.getFileName() + ".", ".migrating");
        try {
            Files.copy(logPath, staged, StandardCopyOption.REPLACE_EXISTING);
            try (LogSegment candidate = openSegment(staged, 0)) {
                candidate.scanRecords(0, false, maxRecordSize);
                candidate.sync();
            }
            Files.move(staged, destination, StandardCopyOption.ATOMIC_MOVE);
            return destination;
        } catch (IOException | RuntimeException failure) {
            try {
                Files.deleteIfExists(staged);
            } catch (IOException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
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
            entries.filter(path -> isSegmentPath(path, baseName))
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
                indexInterval, maxRecordSize, timestampIndexInterval, appendIO);
        segment.open();
        openSegments.add(segment);
        return segment;
    }

    private LogSegment createSegment(long baseOffset) {
        Path path = segmentPath(baseOffset);
        try {
            Files.createFile(path);
            LogSegment segment = openSegment(path, baseOffset);
            try {
                appendIO.initialize(segment);
                return segment;
            } catch (IOException | RuntimeException failure) {
                closeAfterFailure(segment, failure);
                throw failure;
            }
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

    private void closeAfterFailure(LogSegment segment, Exception failure) {
        try {
            appendIO.close(segment);
        } catch (IOException | RuntimeException closeFailure) {
            failure.addSuppressed(closeFailure);
        }
    }

    private void closeAfterFailure(Throwable failure) {
        try {
            close();
        } catch (RuntimeException | Error closeFailure) {
            failure.addSuppressed(closeFailure);
        }
    }

    private void validateReadOffset(long offset) {
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be non-negative");
        }
    }

    private void ensureOpen() {
        if (closing || closed || segments.isEmpty()) {
            throw new IllegalStateException("Partition log is closed");
        }
        for (LogSegment segment : segments) {
            if (!segment.isOpen()) {
                throw new IllegalStateException("Partition log is closed");
            }
        }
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
