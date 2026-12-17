package com.minikafka.network;

import com.minikafka.BrokerService;
import com.minikafka.LogIOException;
import com.minikafka.TopicAlreadyExistsException;
import com.minikafka.TopicMetadata;
import com.minikafka.UnknownTopicException;
import com.minikafka.protocol.CreateTopicRequest;
import com.minikafka.protocol.CreateTopicResponse;
import com.minikafka.protocol.ErrorCode;
import com.minikafka.protocol.FetchResponse;
import com.minikafka.protocol.MetadataRequest;
import com.minikafka.protocol.MetadataResponse;
import com.minikafka.protocol.PingResponse;
import com.minikafka.protocol.ProduceResponse;
import com.minikafka.protocol.ProtocolConstants;
import com.minikafka.protocol.ProtocolRequest;
import com.minikafka.protocol.ProtocolResponse;

import java.util.ArrayList;
import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Adapts binary-protocol request models to broker-service operations. */
public final class BrokerRequestHandler implements RequestHandler {
    private static final Logger LOGGER =
            Logger.getLogger(BrokerRequestHandler.class.getName());
    private final BrokerService broker;

    public BrokerRequestHandler(BrokerService broker) {
        if (broker == null) {
            throw new IllegalArgumentException("broker must not be null");
        }
        this.broker = broker;
    }

    @Override
    public ProtocolResponse handle(ProtocolRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("request must not be null");
        }
        try {
            broker.ping();
            return switch (request.apiKey()) {
                case PING -> new ProtocolResponse(request.correlationId(),
                        new PingResponse(ErrorCode.NONE));
                case CREATE_TOPIC -> createTopic(request,
                        (CreateTopicRequest) request.body());
                case METADATA -> metadata(request, (MetadataRequest) request.body());
                case PRODUCE -> new ProtocolResponse(request.correlationId(),
                        new ProduceResponse(ErrorCode.UNSUPPORTED_OPERATION, 0L));
                case FETCH -> new ProtocolResponse(request.correlationId(),
                        new FetchResponse(ErrorCode.UNSUPPORTED_OPERATION,
                                "", 0, 0L, new byte[0]));
            };
        } catch (TopicAlreadyExistsException e) {
            return ProtocolErrorResponses.forRequest(request, ErrorCode.INVALID_ARGUMENT);
        } catch (UnknownTopicException e) {
            return ProtocolErrorResponses.forRequest(request, ErrorCode.UNKNOWN_TOPIC);
        } catch (IllegalArgumentException e) {
            return ProtocolErrorResponses.forRequest(request, ErrorCode.INVALID_ARGUMENT);
        } catch (LogIOException | IllegalStateException e) {
            return ProtocolErrorResponses.forRequest(request, ErrorCode.INTERNAL_ERROR);
        } catch (RuntimeException e) {
            LOGGER.log(Level.SEVERE, "Broker request failed", e);
            return ProtocolErrorResponses.forRequest(request, ErrorCode.INTERNAL_ERROR);
        }
    }

    private ProtocolResponse createTopic(
            ProtocolRequest request, CreateTopicRequest body) {
        if (body.replicationFactor() == 0) {
            return ProtocolErrorResponses.forRequest(request, ErrorCode.INVALID_ARGUMENT);
        }
        if (body.replicationFactor() != 1) {
            return ProtocolErrorResponses.forRequest(request, ErrorCode.UNSUPPORTED_OPERATION);
        }
        TopicMetadata metadata = broker.createTopic(body.topic(), body.partitionCount());
        return new ProtocolResponse(request.correlationId(),
                new CreateTopicResponse(ErrorCode.NONE, metadata.topicName(),
                        metadata.partitionCount()));
    }

    private ProtocolResponse metadata(
            ProtocolRequest request, MetadataRequest body) {
        List<String> requested = body.topics().isEmpty()
                ? broker.listTopics()
                : body.topics();
        if (requested.size() > ProtocolConstants.MAX_TOPIC_COUNT) {
            return ProtocolErrorResponses.forRequest(request, ErrorCode.INTERNAL_ERROR);
        }

        List<MetadataResponse.TopicMetadata> responseTopics =
                new ArrayList<>(requested.size());
        for (String topic : requested) {
            try {
                TopicMetadata metadata = broker.getTopicMetadata(topic);
                responseTopics.add(new MetadataResponse.TopicMetadata(
                        metadata.topicName(), metadata.partitionCount(), ErrorCode.NONE));
            } catch (UnknownTopicException e) {
                responseTopics.add(new MetadataResponse.TopicMetadata(
                        responseTopicName(topic), 0, ErrorCode.UNKNOWN_TOPIC));
            } catch (IllegalArgumentException e) {
                responseTopics.add(new MetadataResponse.TopicMetadata(
                        responseTopicName(topic), 0, ErrorCode.INVALID_ARGUMENT));
            }
        }
        return new ProtocolResponse(request.correlationId(),
                new MetadataResponse(ErrorCode.NONE, responseTopics));
    }

    private static String responseTopicName(String topic) {
        return topic.length() <= 249 ? topic : "";
    }
}
