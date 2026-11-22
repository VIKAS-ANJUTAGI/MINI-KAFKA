package com.minikafka;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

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
        long position = 0;
        long fileLength = file.length();
        long currentOffset = expectedOffset;
        long validRecords = 0;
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

            position = recordEnd;
            currentOffset++;
            validRecords++;
        }

        recordCount = validRecords;
        index = PartitionIndex.loadOrRebuild(
                path, indexPath, indexInterval, maxRecordSize, baseOffset);
        timestampIndex = TimestampIndex.loadOrRebuild(
                path, timestampIndexPath, timestampIndexInterval,
                maxRecordSize, baseOffset);
        lastTimestamp = validRecords == 0
                ? 0
                : readLastRecordTimestamp();
        return new PartitionLog.SegmentRecovery(
                validRecords, currentOffset, invalid);
    }

    public Optional<LogRecord> read(
            long targetOffset, long position, int maxSize) throws IOException {
        file.seek(position);
        long currentOffset = 0;
        while (true) {
            long filePosition = file.getFilePointer();
            if (filePosition >= file.length()) {
                return Optional.empty();
            }
            ParsedHeader parsed = readHeader(filePosition);
            int magic = parsed.magic();
            int version = parsed.version();
            int totalLength = parsed.totalLength();
            long recordOffset = parsed.recordOffset();
            long timestamp = parsed.timestamp();
            int payloadLength = parsed.payloadLength();
            int reserved = parsed.reserved();
            int checksum = parsed.checksum();
            validateHeader(filePosition, magic, version, totalLength,
                    recordOffset, payloadLength, reserved, targetOffset);

            if ((long) payloadLength > file.length() - file.getFilePointer()) {
                throw corruption(filePosition, "incomplete payload");
            }
            byte[] payload = new byte[payloadLength];
            file.readFully(payload);
            int actual = LogChecksum.crc32c(
                    parsed.headerBytes(), parsed.headerSize() - 4, payload);
            if (actual != checksum) {
                throw corruption(filePosition, "CRC32C mismatch");
            }
            if (recordOffset == targetOffset) {
                return Optional.of(new LogRecord(recordOffset, timestamp, payload));
            }
            currentOffset = recordOffset + 1;
            if (currentOffset > targetOffset) {
                return Optional.empty();
            }
        }
    }

    public List<LogRecord> readRange(
            long startOffset, long endOffset, long position,
            int maxSize) throws IOException {
        file.seek(position);
        List<LogRecord> result = new ArrayList<>();
        long segmentEnd = baseOffset + recordCount;

        while (startOffset < endOffset && startOffset < segmentEnd) {
            long filePosition = file.getFilePointer();
            if (filePosition >= file.length()) {
                break;
            }
            ParsedHeader parsed = readHeader(filePosition);
            int magic = parsed.magic();
            int version = parsed.version();
            int totalLength = parsed.totalLength();
            long recordOffset = parsed.recordOffset();
            long timestamp = parsed.timestamp();
            int payloadLength = parsed.payloadLength();
            int reserved = parsed.reserved();
            int checksum = parsed.checksum();

            validateHeader(filePosition, magic, version, totalLength,
                    recordOffset, payloadLength, reserved, startOffset);
            if ((long) payloadLength > file.length() - file.getFilePointer()) {
                throw corruption(filePosition, "incomplete payload");
            }
            byte[] payload = new byte[payloadLength];
            file.readFully(payload);
            int actual = LogChecksum.crc32c(
                    parsed.headerBytes(), parsed.headerSize() - 4, payload);
            if (actual != checksum) {
                throw corruption(filePosition, "CRC32C mismatch");
            }
            if (recordOffset >= startOffset) {
                result.add(new LogRecord(recordOffset, timestamp, payload));
            }
            if (recordOffset >= endOffset - 1) {
                break;
            }
            startOffset = recordOffset + 1;
            if (result.size() >= endOffset - baseOffset) {
                break;
            }
        }
        return result;
    }

    private void validateHeader(long position, int magic, int version,
                                int totalLength, long recordOffset,
                                int payloadLength, int reserved,
                                long targetOffset) {
        if (magic != PartitionLog.MAGIC) {
            throw corruption(position, "invalid magic");
        }
        if (version != PartitionLog.RECORD_VERSION
                && version != PartitionLog.LEGACY_RECORD_VERSION) {
            throw corruption(position, "unsupported record version " + version);
        }
        int headerSize = version == PartitionLog.RECORD_VERSION
                ? PartitionLog.RECORD_HEADER_SIZE
                : PartitionLog.LEGACY_RECORD_HEADER_SIZE;
        if (payloadLength < 0
                || payloadLength > maxRecordSize - headerSize
                || totalLength != headerSize + payloadLength) {
            throw corruption(position, "invalid record length");
        }
        if (reserved != 0) {
            throw corruption(position, "non-zero reserved header field");
        }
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
                    magic, version, totalLength, recordOffset, 0,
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
                    magic, version, totalLength, recordOffset, timestamp,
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
            int magic,
            int version,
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

    public java.util.OptionalLong offsetForTimestamp(
            long timestamp, int maxSize) throws IOException {
        if (timestampIndex == null || timestampIndex.isEmpty()) {
            return java.util.OptionalLong.empty();
        }

        TimestampEntry start = timestampIndex.floor(timestamp);
        long position = start == null ? 0 : start.position();
        file.seek(position);
        while (file.getFilePointer() < file.length()) {
            long recordPosition = file.getFilePointer();
            ParsedHeader parsed = readHeader(recordPosition);
            int payloadLength = parsed.payloadLength();
            if ((long) payloadLength > file.length() - file.getFilePointer()) {
                throw corruption(recordPosition, "incomplete payload");
            }
            byte[] payload = new byte[payloadLength];
            file.readFully(payload);
            int actual = LogChecksum.crc32c(
                    parsed.headerBytes(), parsed.headerSize() - 4, payload);
            if (actual != parsed.checksum()) {
                throw corruption(recordPosition, "CRC32C mismatch");
            }

            if (parsed.timestamp() >= timestamp) {
                return java.util.OptionalLong.of(parsed.recordOffset());
            }
            if (file.getFilePointer() >= file.length()) {
                return java.util.OptionalLong.empty();
            }
        }
        return java.util.OptionalLong.empty();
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
