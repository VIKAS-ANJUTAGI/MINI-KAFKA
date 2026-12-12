package com.minikafka.protocol;

public final class UnsupportedApiKeyException extends ProtocolException {
    private final short apiKey;

    public UnsupportedApiKeyException(short apiKey) {
        super("Unsupported API key: " + apiKey);
        this.apiKey = apiKey;
    }

    public short apiKey() {
        return apiKey;
    }
}
