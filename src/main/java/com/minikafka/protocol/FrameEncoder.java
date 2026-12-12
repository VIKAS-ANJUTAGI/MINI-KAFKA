package com.minikafka.protocol;

import java.nio.ByteBuffer;

public final class FrameEncoder {
    private FrameEncoder() {
    }

    public static byte[] encode(Frame frame) {
        return encode(frame.version(), frame.apiKey(), frame.correlationId(), frame.flags(), frame.bodyView());
    }

    private static byte[] encode(short version, ApiKey apiKey, int correlationId, int flags, byte[] body) {
        if (apiKey == null || body == null) {
            throw new IllegalArgumentException("Frame API key and body must not be null");
        }
        if (body.length > ProtocolConstants.MAX_BODY_SIZE) {
            throw new IllegalArgumentException("Frame body exceeds maximum size");
        }
        ByteBuffer buffer = ByteBuffer.allocate(ProtocolConstants.LENGTH_FIELD_SIZE
                + ProtocolConstants.FOLLOWING_HEADER_SIZE + body.length);
        buffer.putInt(ProtocolConstants.FOLLOWING_HEADER_SIZE + body.length);
        buffer.putShort(version);
        buffer.putShort(apiKey.wireValue());
        buffer.putInt(correlationId);
        buffer.putInt(flags);
        buffer.put(body);
        return buffer.array();
    }

    public static byte[] encodeRequest(ProtocolRequest request) throws MalformedFrameException {
        byte[] body = ProtocolCodec.encodeRequestBody(request.body());
        return encode(request.version(), request.apiKey(), request.correlationId(), request.flags(), body);
    }

    public static byte[] encodeResponse(ProtocolResponse response) throws MalformedFrameException {
        byte[] body = ProtocolCodec.encodeResponseBody(response.body());
        return encode(response.version(), response.apiKey(), response.correlationId(), response.flags(), body);
    }
}
