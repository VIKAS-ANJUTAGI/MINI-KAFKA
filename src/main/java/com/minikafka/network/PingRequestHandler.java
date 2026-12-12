package com.minikafka.network;

import com.minikafka.protocol.ErrorCode;
import com.minikafka.protocol.PingResponse;
import com.minikafka.protocol.ProtocolRequest;
import com.minikafka.protocol.ProtocolResponse;

public final class PingRequestHandler implements RequestHandler {
    @Override
    public ProtocolResponse handle(ProtocolRequest request) {
        return new ProtocolResponse(request.correlationId(),
                new PingResponse(ErrorCode.NONE));
    }
}
