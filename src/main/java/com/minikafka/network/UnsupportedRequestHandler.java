package com.minikafka.network;

import com.minikafka.protocol.ProtocolRequest;
import com.minikafka.protocol.ProtocolResponse;
import com.minikafka.protocol.ErrorCode;

public final class UnsupportedRequestHandler implements RequestHandler {
    @Override
    public ProtocolResponse handle(ProtocolRequest request) {
        return ProtocolErrorResponses.forRequest(request, ErrorCode.UNSUPPORTED_OPERATION);
    }
}
