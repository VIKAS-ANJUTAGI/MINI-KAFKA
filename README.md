# MiniKafka

A minimal Java 21 append-only partition log.

## Build and test

```bash
mvn clean test
```

## Phase 1 record format

Each record is stored as a big-endian 32-bit payload length followed by the payload bytes.
Offsets are assigned sequentially from zero and are not stored in the file.

## Phase 2 sparse offset index

`PartitionLog(Path)` uses an index interval of 100. Use
`new PartitionLog(path, interval)` to configure a positive interval.

The index is stored in a sibling `.index` file. It contains a format header and fixed
16-byte entries mapping relative offsets to physical log positions. The index is only
an accelerator; the partition log remains the source of truth and is rebuilt when needed.

## Phase 3 record format

Every log record uses a 32-byte big-endian header followed by the payload:

- 4 bytes: magic `0x4D4B5231`
- 4 bytes: format version `1`
- 4 bytes: total record length
- 8 bytes: message offset
- 4 bytes: payload length
- 4 bytes: reserved field, always zero
- 4 bytes: CRC32C checksum
- payload bytes

CRC32C covers the 28-byte header prefix and payload, excluding the checksum field.

Recovery validates this format sequentially. An incomplete or checksum-invalid
record at the final valid boundary is treated as an interrupted append and truncated.
Corruption before the final record is reported with the partition path and byte position;
the original log is not destroyed.

Append success means the complete record was written to the operating-system page
cache and `FileDescriptor.sync()` completed. It does not assert that power-loss or
hardware durability is guaranteed.

## Segment storage

Partition files are named `<partition>-<20-digit-base-offset>.log`. Each segment has
an adjacent `<segment-base>.index` sparse index. The partition rolls to a new segment
before appending when configured byte size or record count limits are reached.

Use `new PartitionLog(path, indexInterval, maxRecordSize, segmentSize,
segmentRecordLimit)` to configure rolling. The active segment is the only writable
segment. Recovery discovers and validates segment ordering, rebuilds missing indexes,
and preserves the Phase 1 append/read APIs.

## Timestamp index

Timestamped records use a 40-byte version-2 header that stores a signed 64-bit
timestamp in big-endian form. `append(payload, timestamp)` appends an explicitly
timestamped record; `append(payload)` uses the current time.

Each segment maintains a persistent sparse timestamp index. Use
`offsetForTimestamp(timestamp)` to find the earliest offset whose timestamp is
greater than or equal to the requested timestamp. The constructor
`PartitionLog(path, indexInterval, maxRecordSize, segmentSize,
segmentRecordLimit, timestampIndexInterval)` configures the timestamp index interval.
"# MINI-KAFKA" 
