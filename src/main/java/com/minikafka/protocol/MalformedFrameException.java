package com.minikafka.protocol;

public final class MalformedFrameException extends ProtocolException {
    public MalformedFrameException(String message) {
        super(message);
    }

    public MalformedFrameException(String message, Throwable cause) {
        super(message, cause);
    }
}
