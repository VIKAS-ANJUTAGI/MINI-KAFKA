package com.minikafka;

public final class TopicAlreadyExistsException extends IllegalStateException {
    public TopicAlreadyExistsException(String topicName) {
        super("Topic already exists: " + topicName);
    }
}
