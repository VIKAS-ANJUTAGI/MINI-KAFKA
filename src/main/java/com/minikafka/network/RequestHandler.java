package com.minikafka.network;

import com.minikafka.protocol.ProtocolRequest;
import com.minikafka.protocol.ProtocolResponse;

@FunctionalInterface
public interface RequestHandler {
    /**
     * Handles one request. Implementations must be thread-safe because a server invokes
     * this method concurrently for different client connections.
     */
    ProtocolResponse handle(ProtocolRequest request);
}
