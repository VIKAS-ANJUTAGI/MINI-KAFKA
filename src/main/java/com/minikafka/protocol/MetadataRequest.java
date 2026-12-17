package com.minikafka.protocol;

import java.util.ArrayList;
import java.util.List;

public final class MetadataRequest implements RequestBody {
    private final List<String> topics;

    public MetadataRequest(List<String> topics) {
        if (topics == null) throw new IllegalArgumentException("topics must not be null");
        if (topics.size() > ProtocolConstants.MAX_TOPIC_COUNT) {
            throw new IllegalArgumentException("Too many topics");
        }
        List<String> copy = new ArrayList<>(topics.size());
        for (String topic : topics) {
            if (topic == null) throw new IllegalArgumentException("topic must not be null");
            copy.add(topic);
        }
        this.topics = List.copyOf(copy);
    }

    public List<String> topics() {
        return topics;
    }

    @Override
    public ApiKey apiKey() {
        return ApiKey.METADATA;
    }
}
