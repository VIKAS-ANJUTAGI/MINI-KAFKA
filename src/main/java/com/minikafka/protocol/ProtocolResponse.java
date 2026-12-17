package com.minikafka.protocol;

public final class ProtocolResponse {
    private final short version;
    private final int correlationId;
    private final int flags;
    private final ResponseBody body;

    public ProtocolResponse(int correlationId, ResponseBody body) {
        this(ProtocolConstants.VERSION, correlationId, ProtocolConstants.FLAG_RESPONSE, body);
    }

    public ProtocolResponse(short version, int correlationId, int flags, ResponseBody body) {
        if (version != ProtocolConstants.VERSION) throw new IllegalArgumentException("Unsupported protocol version");
        if ((flags & ~ProtocolConstants.FLAG_RESPONSE) != 0) throw new IllegalArgumentException("Unsupported response flags");
        if ((flags & ProtocolConstants.FLAG_RESPONSE) == 0) throw new IllegalArgumentException("Response flag must be set");
        if (body == null) throw new IllegalArgumentException("body must not be null");
        if (body.apiKey() == null) throw new IllegalArgumentException("API key must not be null");
        if (body.status() == null) throw new IllegalArgumentException("status must not be null");
        this.version = version;
        this.correlationId = correlationId;
        this.flags = flags;
        this.body = body;
    }

    public short version() { return version; }
    public int correlationId() { return correlationId; }
    public int flags() { return flags; }
    public ResponseBody body() { return body; }
    public ApiKey apiKey() { return body.apiKey(); }
    public ErrorCode status() { return body.status(); }
}
