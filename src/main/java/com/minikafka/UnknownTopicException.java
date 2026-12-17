package com.minikafka;

public final class UnknownTopicException extends IllegalArgumentException {
    public UnknownTopicException(String topicName) {
        super("Unknown topic: " + topicName);
    }
}
