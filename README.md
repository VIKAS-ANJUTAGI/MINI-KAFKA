# MiniKafka

A minimal Java 21 append-only partition log.

## Build and test

```bash
mvn clean test
```

## Segment storage and recovery

A partition stores message history in numbered files named
`<partition>-<20-digit-base-offset>.log`. Only the last segment receives appends.
The byte-size and record-count thresholds trigger a roll and can leave an empty
active segment. The byte threshold is checked against the current file length.
Offsets start at zero and continue across rolls.

Use `PartitionLog(path, indexInterval, maxRecordSize, segmentSize,
segmentRecordLimit, timestampIndexInterval)` to configure the thresholds and
sampling intervals. The shorter constructors supply defaults.

On open, MiniKafka discovers numbered logs, checks that their base offsets and
records are contiguous, and validates the record checksums. A completed segment
must validate in full. The active segment can lose an incomplete trailing header
or payload, or a final record with a bad checksum, during tail repair. Interior
checksum errors fail recovery. Final-record damage and a torn append can look
identical on disk.

Each segment has a rebuildable `.index` and `.timestamp.index`. The offset index
stores absolute logical offsets and segment-local byte positions in 16-byte
entries. `PartitionLog.indexPath()` returns the numbered base-zero offset index.
The default interval is 100. Invalid, stale, or missing index contents are rebuilt
from the corresponding segment.

### One-time legacy import

When numbered logs exist, recovery uses them exclusively, even if a legacy log
or index is present. Normal appends never create or refresh unnumbered mirrors.
When only an unnumbered log exists, MiniKafka copies it to a uniquely named
staging file in the same directory, validates the entire framed stream from
offset zero without tail repair, syncs the staged data, closes it, and atomically
renames it to segment zero. The original stays in place. Reopening uses the
numbered segments. Orphaned `.migrating` files are ignored.

An invalid or incomplete legacy stream fails import before publication. Import
requires filesystem support for a same-directory atomic move. A provider that
cannot supply it causes open to fail, leaving the original available for retry.
Data files are
synced and index files are forced, but directory-entry persistence after power
loss depends on the OS and filesystem. The code does not sync parent directories.

## Record format

New appends write big-endian v2 records. The 40-byte header contains the magic
`0x4D4B5231`, version, total length, 64-bit logical offset, 64-bit timestamp,
payload length, a reserved zero, and CRC32C, in that order. All fields other than
offset and timestamp are 32-bit integers. The payload follows immediately.
CRC32C covers the header preceding the checksum and the complete payload.

Framed v1 records use a 32-byte header with no timestamp and read as timestamp
zero. Both framed versions are supported by legacy import. Earlier unframed,
length-only data has no supported migration decoder.

## Batch reads

`read(offset, maxCount)` returns at most `maxCount` consecutive records in
ascending logical offset order, starting at `offset` and continuing across
segment boundaries. A sparse index supplies the starting byte position. Records
scanned before the requested offset are validated and skipped. Empty partitions,
offsets at or beyond the end, and zero counts yield an empty list. Negative
offsets or counts are rejected. A valid zero-count request also works after close.
Other record reads and appends on a closed partition throw
`IllegalStateException`.

## Timestamp lookup and ordering

`offsetForTimestamp(target)` returns the earliest logical offset whose timestamp
is at least the target, or `OptionalLong.empty()` if none qualifies. Within a
segment, lookup starts at the sample immediately before the first indexed
timestamp at or above the target (or at the first sample). If all samples are
earlier, it starts at the last sample. The forward scan validates framing, size,
and CRC32C, including for records skipped before a match. The default timestamp
sampling interval is 100 records per segment.

Explicit appends accept equal timestamps and reject values below the maximum
timestamp already present anywhere in the partition. An empty partition starts
with a minimum of zero. Implicit appends take the greater of the current wall
clock in milliseconds and that same maximum. Recovery restores the maximum
across segments, including when a roll left the active segment empty.

Older writers could produce a decrease at a segment boundary. These histories
remain readable with their original bytes and offsets. Lookup visits segments
in logical offset order, and future appends must reach the historical maximum.
Timestamps must be nondecreasing *within* each segment. Recovery rejects an
internal decrease with its byte position. Framed v1 records contribute timestamp
zero.

## Partition ownership and append results

Each open `PartitionLog` holds an exclusive OS file lock on
`.<partition>.partition.lock` beside its segments, from before recovery through
close. Contending owners fail immediately. The lock file remains after release.
Leave it in place and use a filesystem that supports exclusive file locking.
Direct file edits and programs that ignore locks can bypass this protection.
Close is serialized with reads and appends. If a segment cannot be closed,
record access remains disabled and ownership is retained; call `close()` again
to retry cleanup. Ownership is released only after segment resources are closed.

| Append result | Meaning for the caller |
|---|---|
| Returned offset | The complete frame was written and data sync succeeded. The record is committed. |
| Rejected | Argument and closed-log errors retain their existing exception types. Operational rejection uses `AppendException.Outcome.REJECTED`. This invocation wrote no record. |
| Unknown | `AppendException.Outcome.UNKNOWN` carries the candidate offset. Write or sync failed and some or all bytes may already be on disk. |

After an unknown outcome the owner rejects further writes and record reads.
Close and reopen to recover. Recovery verifies frames, repairs eligible active
tails, and syncs a nonempty recovered active segment before exposing it. Inspect
the candidate offset before retrying. A complete frame can survive a reported
failure; an incomplete tail can be removed and its offset used after recovery.
A blind retry can duplicate an event. There is no exactly-once delivery guarantee.

Index persistence follows the data commit. Live index entries stay usable on a
persistence failure; recovery rebuilds stale indexes. Inspect
`lastMaintenanceFailure()` for the latest post-commit maintenance error during
the current session. A failed post-commit roll still returns the committed
offset and blocks further appends until reopen. A roll failure before the write
rejects that append. Data sync relies on the storage stack honoring flushes;
files and directory entries have different power-loss guarantees.
