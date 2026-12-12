package com.minikafka;

import java.io.IOException;

/** Package-local I/O boundary for deterministic append failure tests. */
class AppendIO {
    void write(LogSegment segment, byte[] frame) throws IOException {
        segment.append(frame);
    }

    void sync(LogSegment segment) throws IOException {
        segment.sync();
    }

    void persist(PartitionIndex index) {
        index.write();
    }

    void persist(TimestampIndex index) {
        index.write();
    }

    void initialize(LogSegment segment) throws IOException {
        segment.initializeIndex();
    }
}
