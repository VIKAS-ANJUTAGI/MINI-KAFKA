package com.minikafka.protocol;

import java.util.Arrays;

public final class Frame {
    private final short version;
    private final ApiKey apiKey;
    private final int correlationId;
    private final int flags;
    private final byte[] body;

    public Frame(short version, ApiKey apiKey, int correlationId, int flags, byte[] body) {
        this(version, apiKey, correlationId, flags, body, true);
    }

    private Frame(short version, ApiKey apiKey, int correlationId, int flags, byte[] body,
                  boolean copyBody) {
        if (version != ProtocolConstants.VERSION) {
            throw new IllegalArgumentException("Unsupported protocol version: " + version);
        }
        if ((flags & ~ProtocolConstants.FLAG_RESPONSE) != 0) {
            throw new IllegalArgumentException("Unsupported frame flags: " + flags);
        }
        if (apiKey == null) {
            throw new IllegalArgumentException("apiKey must not be null");
        }
        if (body == null) {
            throw new IllegalArgumentException("body must not be null");
        }
        if (body.length > ProtocolConstants.MAX_BODY_SIZE) {
            throw new IllegalArgumentException("Frame body exceeds maximum size");
        }
        this.version = version;
        this.apiKey = apiKey;
        this.correlationId = correlationId;
        this.flags = flags;
        this.body = copyBody ? Arrays.copyOf(body, body.length) : body;
    }

    static Frame decoded(short version, ApiKey apiKey, int correlationId, int flags, byte[] body) {
        return new Frame(version, apiKey, correlationId, flags, body, false);
    }

    public short version() {
        return version;
    }

    public ApiKey apiKey() {
        return apiKey;
    }

    public int correlationId() {
        return correlationId;
    }

    public int flags() {
        return flags;
    }

    public byte[] body() {
        return Arrays.copyOf(body, body.length);
    }

    byte[] bodyView() {
        return body;
    }
}
