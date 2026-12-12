package com.minikafka.network;

import com.minikafka.protocol.CreateTopicResponse;
import com.minikafka.protocol.ErrorCode;
import com.minikafka.protocol.FetchResponse;
import com.minikafka.protocol.MetadataResponse;
import com.minikafka.protocol.PingResponse;
import com.minikafka.protocol.ProduceResponse;
import com.minikafka.protocol.ProtocolRequest;
import com.minikafka.protocol.ProtocolResponse;

final class ProtocolErrorResponses {
    private ProtocolErrorResponses() {
    }

    static ProtocolResponse forRequest(ProtocolRequest request, ErrorCode errorCode) {
        return switch (request.apiKey()) {
            case PING -> new ProtocolResponse(request.correlationId(), new PingResponse(errorCode));
            case PRODUCE -> new ProtocolResponse(request.correlationId(),
                    new ProduceResponse(errorCode, 0L));
            case FETCH -> new ProtocolResponse(request.correlationId(),
                    new FetchResponse(errorCode, "", 0, 0L, new byte[0]));
            case METADATA -> new ProtocolResponse(request.correlationId(),
                    new MetadataResponse(errorCode, java.util.List.of()));
            case CREATE_TOPIC -> new ProtocolResponse(request.correlationId(),
                    new CreateTopicResponse(errorCode, "", 0));
        };
    }
}
