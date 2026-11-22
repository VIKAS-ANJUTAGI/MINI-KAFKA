package com.minikafka;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.List;

public final class PartitionIndex {
    public static final int MAGIC = 0x4D4B4958;
    public static final int VERSION = 1;
    public static final int HEADER_SIZE = 20;
    public static final int ENTRY_SIZE = 16;

    private final Path indexPath;
    private final int interval;
    private final List<OffsetPosition> entries;
    private final boolean rebuilt;
    private final long baseOffset;

    private PartitionIndex(
            Path indexPath, int interval, List<OffsetPosition> entries, boolean rebuilt) {
        this(indexPath, interval, entries, rebuilt, 0);
    }

    private PartitionIndex(
            Path indexPath, int interval, List<OffsetPosition> entries,
            boolean rebuilt, long baseOffset) {
        this.indexPath = indexPath;
        this.interval = interval;
        this.entries = new ArrayList<>(entries);
        this.rebuilt = rebuilt;
        this.baseOffset = baseOffset;
    }

    public static PartitionIndex loadOrRebuild(Path logPath, Path indexPath, int interval) {
        return loadOrRebuild(logPath, indexPath, interval,
                PartitionLog.DEFAULT_MAX_RECORD_SIZE);
    }

    public static PartitionIndex loadOrRebuild(
            Path logPath, Path indexPath, int interval, int maxRecordSize) {
        return loadOrRebuild(logPath, indexPath, interval, maxRecordSize, 0);
    }

    public static PartitionIndex loadOrRebuild(
            Path logPath, Path indexPath, int interval, int maxRecordSize,
            long baseOffset) {
        if (interval <= 0) {
            throw new IllegalArgumentException("indexInterval must be positive");
        }

        List<OffsetPosition> expected =
                scanLog(logPath, interval, maxRecordSize, baseOffset);

        if (Files.exists(indexPath)) {
            try {
                byte[] bytes = Files.readAllBytes(indexPath);
                List<OffsetPosition> existing =
                        parse(indexPath, bytes, interval, baseOffset);
                if (existing.equals(expected)) {
                    return new PartitionIndex(
                            indexPath, interval, existing, false, baseOffset);
                }
            } catch (CorruptedLogException e) {
                // Invalid index format or entries are recoverable and rebuild below.
            } catch (IOException e) {
                throw new LogIOException("Unable to read partition index: " + indexPath, e);
            }
        }

        PartitionIndex rebuiltIndex =
                new PartitionIndex(indexPath, interval, expected, true, baseOffset);
        rebuiltIndex.write();
        return rebuiltIndex;
    }

    public int interval() {
        return interval;
    }

    public Path indexPath() {
        return indexPath;
    }

    public List<OffsetPosition> entries() {
        return List.copyOf(entries);
    }

    public OffsetPosition floor(long offset) {
        return floorRelative(offset);
    }

    public OffsetPosition floorRelative(long offset) {
        int low = 0;
        int high = entries.size() - 1;
        int result = -1;

        while (low <= high) {
            int middle = (low + high) >>> 1;
            long indexedOffset = entries.get(middle).offset();
            if (indexedOffset <= offset) {
                result = middle;
                low = middle + 1;
            } else {
                high = middle - 1;
            }
        }

        if (result < 0) {
            throw new IllegalStateException("Partition index has no entry at or before offset " + offset);
        }
        return entries.get(result);
    }

    public boolean isEmpty() {
        return entries.isEmpty();
    }

    public boolean wasRebuilt() {
        return rebuilt;
    }

    public void appendEntryIfNeeded(long offset, long position) {
        if (offset == baseOffset || offset % interval == 0) {
            OffsetPosition entry = new OffsetPosition(offset, position);
            entries.add(entry);
            try {
                write();
            } catch (RuntimeException e) {
                entries.remove(entries.size() - 1);
                throw e;
            }
        }
    }

    private static List<OffsetPosition> scanLog(
            Path logPath, int interval, int maxRecordSize, long baseOffset) {
        List<OffsetPosition> result = new ArrayList<>();

        try (RandomAccessFile log = new RandomAccessFile(logPath.toFile(), "r")) {
            long fileLength = log.length();
            long position = 0;
            long offset = baseOffset;

            while (position < fileLength) {
                log.seek(position);
                if (fileLength - position < PartitionLog.LEGACY_RECORD_HEADER_SIZE) {
                    throw new CorruptedLogException(
                            logPath + ": incomplete final record at byte " + position);
                }
                byte[] legacyHeader = new byte[PartitionLog.LEGACY_RECORD_HEADER_SIZE];
                log.readFully(legacyHeader);
                ByteBuffer buffer = ByteBuffer.wrap(legacyHeader).order(ByteOrder.BIG_ENDIAN);
                int magic = buffer.getInt();
                int version = buffer.getInt();
                int totalLength = buffer.getInt();
                long recordOffset = buffer.getLong();
                int payloadLength;
                int reserved;
                int checksum;
                int headerSize;
                byte[] header;
                if (version == PartitionLog.LEGACY_RECORD_VERSION) {
                    payloadLength = buffer.getInt();
                    reserved = buffer.getInt();
                    checksum = buffer.getInt();
                    headerSize = PartitionLog.LEGACY_RECORD_HEADER_SIZE;
                    header = legacyHeader;
                } else if (version == PartitionLog.RECORD_VERSION) {
                    if (fileLength - position < PartitionLog.RECORD_HEADER_SIZE) {
                        throw new CorruptedLogException(
                                logPath + ": incomplete version-2 header at byte " + position);
                    }
                    log.seek(position);
                    header = new byte[PartitionLog.RECORD_HEADER_SIZE];
                    log.readFully(header);
                    ByteBuffer version2 = ByteBuffer.wrap(header).order(ByteOrder.BIG_ENDIAN);
                    version2.getInt();
                    version2.getInt();
                    totalLength = version2.getInt();
                    recordOffset = version2.getLong();
                    version2.getLong();
                    payloadLength = version2.getInt();
                    reserved = version2.getInt();
                    checksum = version2.getInt();
                    headerSize = PartitionLog.RECORD_HEADER_SIZE;
                } else {
                    throw new CorruptedLogException(
                            logPath + ": unsupported record version " + version);
                }

                if (magic != PartitionLog.MAGIC
                        || reserved != 0
                        || payloadLength < 0
                        || payloadLength > maxRecordSize - headerSize
                        || totalLength != headerSize + payloadLength) {
                    throw new CorruptedLogException(
                            logPath + ": invalid record structure at byte " + position);
                }
                if (recordOffset != offset) {
                    throw new CorruptedLogException(
                            logPath + ": expected offset " + offset
                                    + " but found " + recordOffset + " at byte " + position);
                }

                long recordEnd = position + (long) totalLength;
                if (recordEnd > fileLength) {
                    throw new CorruptedLogException(
                            logPath + ": incomplete record at offset " + offset
                                    + " at byte " + position);
                }

                byte[] payload = new byte[payloadLength];
                log.readFully(payload);
                int actualChecksum = LogChecksum.crc32c(
                        header, headerSize - 4, payload);
                if (actualChecksum != checksum) {
                    throw new CorruptedLogException(
                            logPath + ": CRC32C mismatch at offset " + offset
                                    + " at byte " + position);
                }

                if (offset == baseOffset || offset % interval == 0) {
                    result.add(new OffsetPosition(offset, position));
                }
                position = recordEnd;
                offset++;
            }
        } catch (CorruptedLogException e) {
            throw e;
        } catch (IOException e) {
            throw new LogIOException("Unable to scan partition log for index recovery: " + logPath, e);
        }

        return result;
    }

    private static List<OffsetPosition> parse(
            Path indexPath, byte[] bytes, int interval) {
        return parse(indexPath, bytes, interval, 0);
    }

    private static List<OffsetPosition> parse(
            Path indexPath, byte[] bytes, int interval, long baseOffset) {
        if (bytes.length < HEADER_SIZE) {
            throw new CorruptedLogException("Truncated partition index: " + indexPath);
        }

        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        int magic = buffer.getInt();
        int version = buffer.getInt();
        int storedInterval = buffer.getInt();
        long entryCount = buffer.getLong();

        if (magic != MAGIC) {
            throw new CorruptedLogException("Invalid partition index magic: " + indexPath);
        }
        if (version != VERSION) {
            throw new CorruptedLogException("Incompatible partition index version: " + version);
        }
        if (storedInterval != interval) {
            throw new CorruptedLogException("Partition index interval mismatch: " + storedInterval);
        }
        if (entryCount < 0 || entryCount > Integer.MAX_VALUE) {
            throw new CorruptedLogException("Invalid partition index entry count: " + entryCount);
        }
        if (bytes.length != HEADER_SIZE + ((long) entryCount * ENTRY_SIZE)) {
            throw new CorruptedLogException("Truncated or oversized partition index: " + indexPath);
        }

        List<OffsetPosition> entries = new ArrayList<>((int) entryCount);
        OffsetPosition previous = null;
        for (int i = 0; i < entryCount; i++) {
            long offset = buffer.getLong();
            long position = buffer.getLong();
            if (offset < 0 || position < 0) {
                throw new CorruptedLogException("Negative partition index entry");
            }
            if (offset != baseOffset && offset % interval != 0) {
                throw new CorruptedLogException("Invalid indexed offset: " + offset);
            }
            if (previous != null
                    && (offset <= previous.offset() || position <= previous.position())) {
                throw new CorruptedLogException("Out-of-order or duplicate partition index entry");
            }
            OffsetPosition entry = new OffsetPosition(offset, position);
            entries.add(entry);
            previous = entry;
        }
        return entries;
    }

    private void write() {
        Path parent = indexPath.toAbsolutePath().getParent();
        if (parent != null) {
            try {
                Files.createDirectories(parent);
            } catch (IOException e) {
                throw new LogIOException("Unable to create partition index directory: " + parent, e);
            }
        }

        String prefix = indexPath.getFileName().toString() + ".tmp";
        try {
            Path temp = Files.createTempFile(parent, prefix, ".tmp");
            try (FileChannel channel = FileChannel.open(
                    temp,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buffer = ByteBuffer.allocate(
                        HEADER_SIZE + entries.size() * ENTRY_SIZE);
                buffer.order(ByteOrder.BIG_ENDIAN);
                buffer.putInt(MAGIC);
                buffer.putInt(VERSION);
                buffer.putInt(interval);
                buffer.putLong(entries.size());
                for (OffsetPosition entry : entries) {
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
        } catch (IOException e) {
            throw new LogIOException("Unable to write partition index: " + indexPath, e);
        }
    }
}
