# MiniKafka Binary Wire Protocol

## Frame

All integers are big-endian.

| Field | Size | Description |
|---|---:|---|
| Length | int32 | Bytes following this length field |
| Version | int16 | Protocol version |
| API key | int16 | Operation key |
| Correlation ID | int32 | Matches response to request |
| Flags | int32 | Bit 0 is set for responses; all other bits are rejected |
| Body | variable | API-specific encoding |

The length field must describe 12 to 16 MiB minus 4 bytes, and version must be 1.
A complete frame is at most 16 MiB including the length field. Body and frame buffers
are bounded before allocation. Encoders reject strings over 65,535 UTF-8 bytes, metadata
topic lists over 1024 entries, and fields that would make the encoded body exceed its limit.

## Constants

| API key | Name |
|---:|---|
| 0 | PING |
| 1 | PRODUCE |
| 2 | FETCH |
| 3 | METADATA |
| 4 | CREATE_TOPIC |

Response bodies begin with int16 status:

| Status | Numeric |
|---|---:|
| NONE | 0 |
| UNSUPPORTED_VERSION | 1 |
| UNSUPPORTED_OPERATION | 2 |
| MALFORMED_REQUEST | 3 |
| INVALID_ARGUMENT | 4 |
| UNKNOWN_TOPIC | 5 |
| INTERNAL_ERROR | 6 |

Status values apply to the API operation. A nonzero status is still carried in the
operation's normal response layout; fields without meaningful values use the documented
neutral value supplied by that handler. Unknown status numbers are malformed. Unsupported
versions and unknown API keys are rejected and close the connection; the server does not
silently reinterpret them as a different operation.

## Length-Prefixed Fields

- UTF-8 string: int16 unsigned byte length followed by exactly that many bytes.
- Byte array: int32 signed length, which must be nonnegative, followed by exactly that many bytes.
- Invalid UTF-8, negative lengths, truncated fields, and trailing body bytes are malformed.

## Request Bodies

- PING: no fields.
- PRODUCE: string topic, int32 partition, int64 timestamp epoch milliseconds, byte array payload.
- FETCH: string topic, int32 partition, int64 offset, int32 maxBytes.
- METADATA: int16 topic count, followed by that many UTF-8 topic strings.
- CREATE_TOPIC: string topic, int32 partitionCount, int32 replicationFactor.

## Response Bodies

- PING: int16 status.
- PRODUCE: int16 status, int64 baseOffset.
- FETCH: int16 status, string topic, int32 partition, int64 nextOffset, byte array payload.
- METADATA: int16 status, int16 topic count, then for each topic:
  string topic, int32 partitionCount, int16 topic status.
- CREATE_TOPIC: int16 status, string topic, int32 partitionCount.

Offsets are signed int64 values and must be nonnegative in public request models.
Timestamps are epoch milliseconds. Partition IDs and partition counts must be nonnegative.

## Error and Fragment Semantics

The decoder is incremental and supports fragmented and combined frames. It retains at most
one incomplete frame, with an aggregate complete-frame limit of 16 MiB. It rejects declared
frames larger than the limit before allocating their bodies. Unsupported API keys and
versions are rejected. A response must repeat the request correlation ID,
API key, protocol version, and response flag. EOF with incomplete or trailing bytes
is a malformed connection and is closed locally.

## Thread Safety and Lifecycle

`FrameDecoder` may be fed from one connection-owning thread and synchronizes its state.
`TcpServer` is one-shot, binds to loopback and port 0 by default, processes requests
sequentially on each persistent connection, and handles separate connections concurrently.
It limits active connections to 25 by default and never permits more than 25. Thus
incomplete inbound frame buffers are bounded by 25 × 16 MiB, in addition to bounded
per-connection read buffers and a single frame/request-response processing path per
connection. It closes active sockets
on shutdown and waits up to five seconds each for the accept thread and connection workers.
Handler runtime failures and mismatched
handler responses are converted to `INTERNAL_ERROR` responses. `RequestHandler.handle`
may run concurrently and handler
implementations must be thread-safe. `TcpClient` maintains a persistent connection and
serializes concurrent `send` calls so that response correlation is unambiguous. Neither
network interfaces depend on storage classes or storage record layouts.
