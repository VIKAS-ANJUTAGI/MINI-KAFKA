package com.minikafka.protocol;

public record CreateTopicRequest(String topic, int partitionCount, int replicationFactor) implements RequestBody {
    public CreateTopicRequest {
        if (topic == null) throw new IllegalArgumentException("topic must not be null");
        if (partitionCount < 0) throw new IllegalArgumentException("partitionCount must be nonnegative");
        if (replicationFactor < 0) throw new IllegalArgumentException("replicationFactor must be nonnegative");
    }

    @Override
    public ApiKey apiKey() {
        return ApiKey.CREATE_TOPIC;
    }
}
