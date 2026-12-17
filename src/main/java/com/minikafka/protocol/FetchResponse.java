package com.minikafka.protocol;

import java.util.Arrays;

public final class FetchResponse implements ResponseBody {
    private final ErrorCode status;
    private final String topic;
    private final int partition;
    private final long nextOffset;
    private final byte[] payload;

    public FetchResponse(ErrorCode status, String topic, int partition, long nextOffset, byte[] payload) {
        this(status, topic, partition, nextOffset, payload, true);
    }

    private FetchResponse(ErrorCode status, String topic, int partition, long nextOffset,
                          byte[] payload, boolean copyPayload) {
        if (status == null) throw new IllegalArgumentException("status must not be null");
        if (topic == null) throw new IllegalArgumentException("topic must not be null");
        if (partition < 0) throw new IllegalArgumentException("partition must be nonnegative");
        if (nextOffset < 0) throw new IllegalArgumentException("nextOffset must be nonnegative");
        if (payload == null) throw new IllegalArgumentException("payload must not be null");
        if (payload.length > ProtocolConstants.MAX_BODY_SIZE) {
            throw new IllegalArgumentException("payload exceeds maximum frame body size");
        }
        this.status = status;
        this.topic = topic;
        this.partition = partition;
        this.nextOffset = nextOffset;
        this.payload = copyPayload ? Arrays.copyOf(payload, payload.length) : payload;
    }

    static FetchResponse decoded(ErrorCode status, String topic, int partition,
                                 long nextOffset, byte[] payload) {
        return new FetchResponse(status, topic, partition, nextOffset, payload, false);
    }

    public ErrorCode status() { return status; }
    public String topic() { return topic; }
    public int partition() { return partition; }
    public long nextOffset() { return nextOffset; }
    public byte[] payload() { return Arrays.copyOf(payload, payload.length); }
    public java.util.List<FetchRecord> records() throws MalformedFrameException {
        return FetchPayloadCodec.decode(payload);
    }
    byte[] payloadView() { return payload; }

    @Override
    public ApiKey apiKey() {
        return ApiKey.FETCH;
    }
}
