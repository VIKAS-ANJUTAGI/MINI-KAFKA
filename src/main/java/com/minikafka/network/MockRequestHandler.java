package com.minikafka.network;

import com.minikafka.protocol.CreateTopicResponse;
import com.minikafka.protocol.ErrorCode;
import com.minikafka.protocol.FetchRequest;
import com.minikafka.protocol.FetchResponse;
import com.minikafka.protocol.MetadataRequest;
import com.minikafka.protocol.MetadataResponse;
import com.minikafka.protocol.PingResponse;
import com.minikafka.protocol.ProduceResponse;
import com.minikafka.protocol.ProtocolRequest;
import com.minikafka.protocol.ProtocolResponse;
import com.minikafka.protocol.CreateTopicRequest;

import java.util.ArrayList;
import java.util.List;

public final class MockRequestHandler implements RequestHandler {
    @Override
    public ProtocolResponse handle(ProtocolRequest request) {
        return switch (request.apiKey()) {
            case PING -> new ProtocolResponse(request.correlationId(), new PingResponse(ErrorCode.NONE));
            case PRODUCE -> new ProtocolResponse(request.correlationId(),
                    new ProduceResponse(ErrorCode.NONE, 0L));
            case FETCH -> {
                FetchRequest body = (FetchRequest) request.body();
                yield new ProtocolResponse(request.correlationId(),
                        new FetchResponse(ErrorCode.NONE, body.topic(), body.partition(),
                                body.offset(), new byte[0]));
            }
            case METADATA -> {
                MetadataRequest body = (MetadataRequest) request.body();
                List<MetadataResponse.TopicMetadata> topics = new ArrayList<>();
                for (String topic : body.topics()) {
                    topics.add(new MetadataResponse.TopicMetadata(topic, 1, ErrorCode.NONE));
                }
                yield new ProtocolResponse(request.correlationId(),
                        new MetadataResponse(ErrorCode.NONE, topics));
            }
            case CREATE_TOPIC -> {
                CreateTopicRequest body = (CreateTopicRequest) request.body();
                yield new ProtocolResponse(request.correlationId(),
                        new CreateTopicResponse(ErrorCode.NONE, body.topic(), body.partitionCount()));
            }
        };
    }
}
