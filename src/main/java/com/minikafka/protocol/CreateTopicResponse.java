package com.minikafka.protocol;

public record CreateTopicResponse(ErrorCode status, String topic, int partitionCount) implements ResponseBody {
    public CreateTopicResponse {
        if (status == null) throw new IllegalArgumentException("status must not be null");
        if (topic == null) throw new IllegalArgumentException("topic must not be null");
        if (partitionCount < 0) throw new IllegalArgumentException("partitionCount must be nonnegative");
    }

    @Override
    public ApiKey apiKey() {
        return ApiKey.CREATE_TOPIC;
    }
}
