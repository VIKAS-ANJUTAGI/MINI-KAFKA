package com.minikafka.protocol;

public record FetchRequest(String topic, int partition, long offset, int maxBytes) implements RequestBody {
    public FetchRequest {
        if (topic == null) throw new IllegalArgumentException("topic must not be null");
        if (partition < 0) throw new IllegalArgumentException("partition must be nonnegative");
        if (offset < 0) throw new IllegalArgumentException("offset must be nonnegative");
        if (maxBytes < 0) throw new IllegalArgumentException("maxBytes must be nonnegative");
        if (maxBytes > ProtocolConstants.MAX_BODY_SIZE) {
            throw new IllegalArgumentException("maxBytes exceeds maximum frame body size");
        }
    }

    @Override
    public ApiKey apiKey() {
        return ApiKey.FETCH;
    }
}
