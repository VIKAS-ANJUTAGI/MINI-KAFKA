package com.minikafka.protocol;

import java.util.Arrays;

public final class ProduceRequest implements RequestBody {
    private final String topic;
    private final int partition;
    private final long timestamp;
    private final byte[] payload;

    public ProduceRequest(String topic, int partition, long timestamp, byte[] payload) {
        this(topic, partition, timestamp, payload, true);
    }

    private ProduceRequest(String topic, int partition, long timestamp, byte[] payload, boolean copyPayload) {
        if (topic == null) throw new IllegalArgumentException("topic must not be null");
        if (partition < 0) throw new IllegalArgumentException("partition must be nonnegative");
        if (payload == null) throw new IllegalArgumentException("payload must not be null");
        if (payload.length > ProtocolConstants.MAX_BODY_SIZE) {
            throw new IllegalArgumentException("payload exceeds maximum frame body size");
        }
        this.topic = topic;
        this.partition = partition;
        this.timestamp = timestamp;
        this.payload = copyPayload ? Arrays.copyOf(payload, payload.length) : payload;
    }

    static ProduceRequest decoded(String topic, int partition, long timestamp, byte[] payload) {
        return new ProduceRequest(topic, partition, timestamp, payload, false);
    }

    public String topic() { return topic; }
    public int partition() { return partition; }
    public long timestamp() { return timestamp; }
    public byte[] payload() { return Arrays.copyOf(payload, payload.length); }
    byte[] payloadView() { return payload; }

    @Override
    public ApiKey apiKey() {
        return ApiKey.PRODUCE;
    }
}
