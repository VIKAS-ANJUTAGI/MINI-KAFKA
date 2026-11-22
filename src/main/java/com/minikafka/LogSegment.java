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
    private RandomAccessFile file;
    private PartitionIndex index;
    private long recordCount;
    private boolean immutable;

    public LogSegment(Path path, long baseOffset, Path indexPath,
                      int indexInterval, int maxRecordSize) {
        this.path = path;
        this.baseOffset = baseOffset;
        this.indexPath = indexPath;
        this.indexInterval = indexInterval;
        this.maxRecordSize = maxRecordSize;
    }

    public void open() throws IOException {
        file = new RandomAccessFile(path.toFile(), "rw");
    }

    public void initializeIndex() {
        index = PartitionIndex.loadOrRebuild(
                path, indexPath, indexInterval, maxRecordSize, baseOffset);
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
            if (fileLength - position < PartitionLog.RECORD_HEADER_SIZE) {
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
            byte[] header = new byte[PartitionLog.RECORD_HEADER_SIZE];
            file.readFully(header);
            ByteBuffer buffer = ByteBuffer.wrap(header).order(ByteOrder.BIG_ENDIAN);
            int magic = buffer.getInt();
            int version = buffer.getInt();
            int totalLength = buffer.getInt();
            long recordOffset = buffer.getLong();
            int payloadLength = buffer.getInt();
            int reserved = buffer.getInt();
            int checksum = buffer.getInt();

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
            if (version != PartitionLog.RECORD_VERSION) {
                throw corruption(position,
                        "unsupported record version " + version);
            }
            if (payloadLength < 0
                    || payloadLength > maxSize - PartitionLog.RECORD_HEADER_SIZE
                    || totalLength != PartitionLog.RECORD_HEADER_SIZE + payloadLength) {
                if (active && payloadLength < 0
                        && position + PartitionLog.RECORD_HEADER_SIZE == fileLength) {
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
                    header, PartitionLog.RECORD_HEADER_SIZE - 4, payload);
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
            ByteBuffer header = ByteBuffer.allocate(
                    PartitionLog.RECORD_HEADER_SIZE);
            file.readFully(header.array());
            header.order(ByteOrder.BIG_ENDIAN);
            header.rewind();
            int magic = header.getInt();
            int version = header.getInt();
            int totalLength = header.getInt();
            long recordOffset = header.getLong();
            int payloadLength = header.getInt();
            int reserved = header.getInt();
            int checksum = header.getInt();
            validateHeader(filePosition, magic, version, totalLength,
                    recordOffset, payloadLength, reserved, targetOffset);

            if ((long) payloadLength > file.length() - file.getFilePointer()) {
                throw corruption(filePosition, "incomplete payload");
            }
            byte[] payload = new byte[payloadLength];
            file.readFully(payload);
            int actual = LogChecksum.crc32c(
                    header.array(), PartitionLog.RECORD_HEADER_SIZE - 4, payload);
            if (actual != checksum) {
                throw corruption(filePosition, "CRC32C mismatch");
            }
            if (recordOffset == targetOffset) {
                return Optional.of(new LogRecord(recordOffset, payload));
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
            byte[] headerBytes = new byte[PartitionLog.RECORD_HEADER_SIZE];
            file.readFully(headerBytes);
            ByteBuffer header = ByteBuffer.wrap(headerBytes)
                    .order(ByteOrder.BIG_ENDIAN);
            int magic = header.getInt();
            int version = header.getInt();
            int totalLength = header.getInt();
            long recordOffset = header.getLong();
            int payloadLength = header.getInt();
            int reserved = header.getInt();
            int checksum = header.getInt();

            validateHeader(filePosition, magic, version, totalLength,
                    recordOffset, payloadLength, reserved, startOffset);
            if ((long) payloadLength > file.length() - file.getFilePointer()) {
                throw corruption(filePosition, "incomplete payload");
            }
            byte[] payload = new byte[payloadLength];
            file.readFully(payload);
            int actual = LogChecksum.crc32c(
                    headerBytes, PartitionLog.RECORD_HEADER_SIZE - 4, payload);
            if (actual != checksum) {
                throw corruption(filePosition, "CRC32C mismatch");
            }
            if (recordOffset >= startOffset) {
                result.add(new LogRecord(recordOffset, payload));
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
        if (version != PartitionLog.RECORD_VERSION) {
            throw corruption(position, "unsupported record version " + version);
        }
        if (payloadLength < 0
                || payloadLength > maxRecordSize - PartitionLog.RECORD_HEADER_SIZE
                || totalLength != PartitionLog.RECORD_HEADER_SIZE + payloadLength) {
            throw corruption(position, "invalid record length");
        }
        if (reserved != 0) {
            throw corruption(position, "non-zero reserved header field");
        }
    }

    public boolean indexRebuilt() {
        return index.wasRebuilt();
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
