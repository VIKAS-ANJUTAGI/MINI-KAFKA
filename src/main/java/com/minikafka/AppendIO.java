package com.minikafka;

import java.io.IOException;
import java.nio.file.Path;

/** Package-local I/O boundary for deterministic append failure tests. */
class AppendIO {
    void write(LogSegment segment, byte[] frame) throws IOException {
        segment.append(frame);
    }

    void truncate(LogSegment segment, long length) throws IOException {
        segment.truncate(length);
    }

    void sync(LogSegment segment) throws IOException {
        segment.sync();
    }

    void close(LogSegment segment) throws IOException {
        segment.close();
    }

    void persist(PartitionIndex index) {
        index.write();
    }

    void persist(TimestampIndex index) {
        index.write();
    }

    PartitionIndex loadPartitionIndex(Path logPath, Path indexPath, int interval,
                                      int maxRecordSize, long baseOffset) {
        return PartitionIndex.loadOrRebuild(
                logPath, indexPath, interval, maxRecordSize, baseOffset, this);
    }

    TimestampIndex loadTimestampIndex(Path segmentPath, Path indexPath, int interval,
                                      int maxRecordSize, long baseOffset) {
        return TimestampIndex.loadOrRebuild(
                segmentPath, indexPath, interval, maxRecordSize, baseOffset, this);
    }

    void rebuild(PartitionIndex index) {
        index.write();
    }

    void rebuild(TimestampIndex index) {
        index.write();
    }

    void initialize(LogSegment segment) throws IOException {
        segment.initializeIndex();
    }
}
