package com.minikafka.protocol;

import java.util.ArrayList;
import java.util.List;

public record MetadataResponse(ErrorCode status, List<TopicMetadata> topics) implements ResponseBody {
    public MetadataResponse {
        if (status == null) throw new IllegalArgumentException("status must not be null");
        if (topics == null) throw new IllegalArgumentException("topics must not be null");
        if (topics.size() > ProtocolConstants.MAX_TOPIC_COUNT) {
            throw new IllegalArgumentException("Too many topics");
        }
        topics = List.copyOf(new ArrayList<>(topics));
    }

    @Override
    public ApiKey apiKey() {
        return ApiKey.METADATA;
    }

    public record TopicMetadata(String topic, int partitionCount, ErrorCode status) {
        public TopicMetadata {
            if (topic == null) throw new IllegalArgumentException("topic must not be null");
            if (partitionCount < 0) throw new IllegalArgumentException("partitionCount must be nonnegative");
            if (status == null) throw new IllegalArgumentException("status must not be null");
        }
    }
}
