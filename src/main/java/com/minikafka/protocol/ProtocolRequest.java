package com.minikafka.protocol;

public final class ProtocolRequest {
    private final short version;
    private final int correlationId;
    private final int flags;
    private final RequestBody body;

    public ProtocolRequest(int correlationId, RequestBody body) {
        this(ProtocolConstants.VERSION, correlationId, 0, body);
    }

    public ProtocolRequest(short version, int correlationId, int flags, RequestBody body) {
        if (version != ProtocolConstants.VERSION) throw new IllegalArgumentException("Unsupported protocol version");
        if (flags != 0) throw new IllegalArgumentException("Request flags must be zero");
        if (body == null) throw new IllegalArgumentException("body must not be null");
        if (body.apiKey() == null) throw new IllegalArgumentException("API key must not be null");
        this.version = version;
        this.correlationId = correlationId;
        this.flags = flags;
        this.body = body;
    }

    public short version() { return version; }
    public int correlationId() { return correlationId; }
    public int flags() { return flags; }
    public RequestBody body() { return body; }
    public ApiKey apiKey() { return body.apiKey(); }
}
