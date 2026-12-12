package com.minikafka;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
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
    private RandomAccessFile file;
    private PartitionIndex index;
    private TimestampIndex timestampIndex;
    private long recordCount;
    private long lastTimestamp;
    private boolean immutable;

    public LogSegment(Path path, long baseOffset, Path indexPath,
                      int indexInterval, int maxRecordSize,
                      int timestampIndexInterval) {
        this.path = path;
        this.baseOffset = baseOffset;
        this.indexPath = indexPath;
        this.indexInterval = indexInterval;
        this.maxRecordSize = maxRecordSize;
        this.timestampIndexInterval = timestampIndexInterval;
        this.timestampIndexPath = timestampIndexPath(path);
    }

    public void open() throws IOException {
        file = new RandomAccessFile(path.toFile(), "rw");
    }

    public void initializeIndex() throws IOException {
        index = PartitionIndex.loadOrRebuild(
                path, indexPath, indexInterval, maxRecordSize, baseOffset);
        timestampIndex = TimestampIndex.loadOrRebuild(
                path, timestampIndexPath, timestampIndexInterval,
                maxRecordSize, baseOffset);
        lastTimestamp = recordCount == 0
                ? 0
                : readLastRecordTimestamp();
    }

    public TimestampIndex timestampIndex() {
        if (timestampIndex == null) {
            timestampIndex = TimestampIndex.loadOrRebuild(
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
        initializeIndex();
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
            if (fileLength - position < PartitionLog.LEGACY_RECORD_HEADER_SIZE) {
                if (active) {
                    truncate(position);
                    invalid++;
                    fileLength = position;
                } else {
                    throw corruption(position,
                            "incomplete record in completed segment");
                }
                break;
            }

            file.seek(position);
            byte[] legacyPrefix = new byte[PartitionLog.LEGACY_RECORD_HEADER_SIZE];
            file.readFully(legacyPrefix);
            ByteBuffer prefix = ByteBuffer.wrap(legacyPrefix).order(ByteOrder.BIG_ENDIAN);
            int magic = prefix.getInt();
            int version = prefix.getInt();
            int totalLength = prefix.getInt();
            long recordOffset = prefix.getLong();
            int payloadLength;
            int reserved;
            int checksum;
            int headerSize;
            byte[] header;
            long timestamp = 0;

            if (version == PartitionLog.LEGACY_RECORD_VERSION) {
                payloadLength = prefix.getInt();
                reserved = prefix.getInt();
                checksum = prefix.getInt();
                headerSize = PartitionLog.LEGACY_RECORD_HEADER_SIZE;
                header = legacyPrefix;
            } else if (version == PartitionLog.RECORD_VERSION) {
                if (fileLength - position < PartitionLog.RECORD_HEADER_SIZE) {
                    if (active) {
                        truncate(position);
                        invalid++;
                        fileLength = position;
                        break;
                    }
                    throw corruption(position, "incomplete version-2 record header");
                }
                file.seek(position);
                header = new byte[PartitionLog.RECORD_HEADER_SIZE];
                file.readFully(header);
                ByteBuffer buffer = ByteBuffer.wrap(header).order(ByteOrder.BIG_ENDIAN);
                buffer.getInt();
                buffer.getInt();
                totalLength = buffer.getInt();
                recordOffset = buffer.getLong();
                timestamp = buffer.getLong();
                payloadLength = buffer.getInt();
                reserved = buffer.getInt();
                checksum = buffer.getInt();
                headerSize = PartitionLog.RECORD_HEADER_SIZE;
            } else {
                throw corruption(position,
                        "unsupported record version " + version);
            }

            if (magic != PartitionLog.MAGIC) {
                if (active && position + 1 == fileLength) {
                    truncate(position);
                    invalid++;
                    fileLength = position;
                    break;
                }
                throw corruption(position,
                        "invalid magic 0x" + Integer.toHexString(magic));
            }
            if (payloadLength < 0
                    || payloadLength > maxSize - headerSize
                    || totalLength != headerSize + payloadLength) {
                if (active && payloadLength < 0
                        && position + headerSize == fileLength) {
                    truncate(position);
                    invalid++;
                    fileLength = position;
                    break;
                }
                throw corruption(position,
                        "invalid record length " + totalLength
                                + " with payload length " + payloadLength);
            }
            if (reserved != 0) {
                throw corruption(position, "non-zero reserved header field");
            }
            if (recordOffset != currentOffset) {
                throw corruption(position,
                        "expected offset " + currentOffset
                                + " but found " + recordOffset);
            }

            long recordEnd = position + (long) totalLength;
            if (recordEnd > fileLength) {
                if (active) {
                    truncate(position);
                    invalid++;
                    fileLength = position;
                } else {
                    throw corruption(position, "incomplete record in completed segment");
                }
                break;
            }

            byte[] payload = new byte[payloadLength];
            file.readFully(payload);
            int actual = LogChecksum.crc32c(
                    header, headerSize - 4, payload);
            if (actual != checksum) {
                if (active && recordEnd == fileLength) {
                    truncate(position);
                    invalid++;
                    fileLength = position;
                    break;
                }
                throw corruption(position, "CRC32C mismatch");
            }

            if (timestamp < previousTimestamp) {
                throw corruption(position, "decreasing timestamp within segment");
            }
            previousTimestamp = timestamp;
            position = recordEnd;
            currentOffset++;
            validRecords++;
        }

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
            ParsedHeader parsed = readHeader(filePosition);
            byte[] payload = readPayload(filePosition, parsed, maxSize);
            if (parsed.recordOffset() == targetOffset) {
                return Optional.of(new LogRecord(targetOffset, parsed.timestamp(), payload));
            }
            if (parsed.recordOffset() > targetOffset) {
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
            ParsedHeader parsed = readHeader(filePosition);
            byte[] payload = readPayload(filePosition, parsed, maxSize);
            long recordOffset = parsed.recordOffset();
            if (recordOffset >= endExclusive) {
                break;
            }
            if (recordOffset >= startOffset) {
                result.add(new LogRecord(recordOffset, parsed.timestamp(), payload));
            }
        }
        return result;
    }

    private byte[] readPayload(long position, ParsedHeader header, int maxSize) throws IOException {
        int length = header.payloadLength();
        long total = (long) header.headerSize() + length;
        if (length < 0 || total > Math.min(maxSize, maxRecordSize) || total != header.totalLength()) {
            throw corruption(position, "invalid record length");
        }
        if (header.reserved() != 0) {
            throw corruption(position, "non-zero reserved header field");
        }
        if (length > file.length() - file.getFilePointer()) {
            throw corruption(position, "incomplete payload");
        }
        byte[] payload = new byte[length];
        file.readFully(payload);
        int checksum = LogChecksum.crc32c(header.headerBytes(), header.headerSize() - 4, payload);
        if (checksum != header.checksum()) {
            throw corruption(position, "CRC32C mismatch");
        }
        return payload;
    }

    private ParsedHeader readHeader(long position) throws IOException {
        if (file.length() - position < PartitionLog.LEGACY_RECORD_HEADER_SIZE) {
            throw corruption(position, "incomplete record header");
        }
        file.seek(position);
        byte[] prefixBytes = new byte[PartitionLog.LEGACY_RECORD_HEADER_SIZE];
        file.readFully(prefixBytes);
        ByteBuffer prefix = ByteBuffer.wrap(prefixBytes).order(ByteOrder.BIG_ENDIAN);
        int magic = prefix.getInt();
        int version = prefix.getInt();
        int totalLength = prefix.getInt();
        long recordOffset = prefix.getLong();

        if (magic != PartitionLog.MAGIC) {
            throw corruption(position, "invalid magic");
        }
        if (version == PartitionLog.LEGACY_RECORD_VERSION) {
            int payloadLength = prefix.getInt();
            int reserved = prefix.getInt();
            int checksum = prefix.getInt();
            file.seek(position + PartitionLog.LEGACY_RECORD_HEADER_SIZE);
            return new ParsedHeader(
                    totalLength, recordOffset, 0,
                    payloadLength, reserved, checksum,
                    prefixBytes, PartitionLog.LEGACY_RECORD_HEADER_SIZE);
        }
        if (version == PartitionLog.RECORD_VERSION) {
            if (file.length() - position < PartitionLog.RECORD_HEADER_SIZE) {
                throw corruption(position, "incomplete record header");
            }
            file.seek(position);
            byte[] headerBytes = new byte[PartitionLog.RECORD_HEADER_SIZE];
            file.readFully(headerBytes);
            ByteBuffer header = ByteBuffer.wrap(headerBytes).order(ByteOrder.BIG_ENDIAN);
            header.getInt();
            header.getInt();
            totalLength = header.getInt();
            recordOffset = header.getLong();
            long timestamp = header.getLong();
            int payloadLength = header.getInt();
            int reserved = header.getInt();
            int checksum = header.getInt();
            return new ParsedHeader(
                    totalLength, recordOffset, timestamp,
                    payloadLength, reserved, checksum,
                    headerBytes, PartitionLog.RECORD_HEADER_SIZE);
        }
        throw corruption(position, "unsupported record version " + version);
    }

    private long readLastRecordTimestamp() throws IOException {
        long position = 0;
        long timestamp = 0;
        while (position < file.length()) {
            ParsedHeader parsed = readHeader(position);
            timestamp = parsed.timestamp();
            position = position + parsed.headerSize() + (long) parsed.payloadLength();
        }
        return timestamp;
    }

    private record ParsedHeader(
            int totalLength,
            long recordOffset,
            long timestamp,
            int payloadLength,
            int reserved,
            int checksum,
            byte[] headerBytes,
            int headerSize) {
    }

    public boolean indexRebuilt() {
        return index.wasRebuilt();
    }

    public OptionalLong offsetForTimestamp(long timestamp, int maxSize) throws IOException {
        file.seek(timestampIndex == null ? 0 : timestampIndex.scanStartPosition(timestamp));
        while (file.getFilePointer() < file.length()) {
            long position = file.getFilePointer();
            ParsedHeader header = readHeader(position);
            readPayload(position, header, maxSize);
            if (header.timestamp() >= timestamp) {
                return OptionalLong.of(header.recordOffset());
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
        if (file != null) {
            file.close();
        }
    }
}
