package com.minikafka.network;

import com.minikafka.BrokerService;
import com.minikafka.AppendException;
import com.minikafka.LogIOException;
import com.minikafka.LogRecord;
import com.minikafka.ProduceResult;
import com.minikafka.TopicAlreadyExistsException;
import com.minikafka.TopicMetadata;
import com.minikafka.UnknownTopicException;
import com.minikafka.protocol.CreateTopicRequest;
import com.minikafka.protocol.CreateTopicResponse;
import com.minikafka.protocol.ErrorCode;
import com.minikafka.protocol.FetchResponse;
import com.minikafka.protocol.FetchPayloadCodec;
import com.minikafka.protocol.FetchRecord;
import com.minikafka.protocol.FetchRequest;
import com.minikafka.protocol.MetadataRequest;
import com.minikafka.protocol.MetadataResponse;
import com.minikafka.protocol.PingResponse;
import com.minikafka.protocol.ProduceRequest;
import com.minikafka.protocol.ProduceResponse;
import com.minikafka.protocol.ProtocolConstants;
import com.minikafka.protocol.ProtocolRequest;
import com.minikafka.protocol.ProtocolResponse;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.nio.charset.StandardCharsets;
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
                case PRODUCE -> produce(request, (ProduceRequest) request.body());
                case FETCH -> fetch(request, (FetchRequest) request.body());
            };
        } catch (AppendException e) {
            long candidateOffset = e.outcome() == AppendException.Outcome.UNKNOWN
                    ? e.offset() : 0L;
            if (e.outcome() == AppendException.Outcome.UNKNOWN) {
                LOGGER.log(Level.WARNING,
                        "Produce outcome is unknown; partition recovery is required", e);
            }
            return new ProtocolResponse(request.correlationId(),
                    new ProduceResponse(ErrorCode.INTERNAL_ERROR, candidateOffset));
        } catch (TopicAlreadyExistsException e) {
            return errorResponse(request, ErrorCode.INVALID_ARGUMENT);
        } catch (UnknownTopicException e) {
            return errorResponse(request, ErrorCode.UNKNOWN_TOPIC);
        } catch (IllegalArgumentException e) {
            return errorResponse(request, ErrorCode.INVALID_ARGUMENT);
        } catch (LogIOException | IllegalStateException e) {
            return errorResponse(request, ErrorCode.INTERNAL_ERROR);
        } catch (RuntimeException e) {
            LOGGER.log(Level.SEVERE, "Broker request failed", e);
            return errorResponse(request, ErrorCode.INTERNAL_ERROR);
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

    private ProtocolResponse produce(
            ProtocolRequest request, ProduceRequest body) {
        ProduceResult result = broker.produce(body.topic(), body.partition(),
                body.payload(), body.timestamp());
        return new ProtocolResponse(request.correlationId(),
                new ProduceResponse(ErrorCode.NONE, result.offset()));
    }

    private ProtocolResponse fetch(ProtocolRequest request, FetchRequest body) {
        TopicMetadata metadata = broker.getTopicMetadata(body.topic());
        if (body.partition() >= metadata.partitionCount()) {
            throw new IllegalArgumentException("Unknown partition");
        }

        int responseOverhead = Short.BYTES * 2
                + metadata.topicName().getBytes(StandardCharsets.UTF_8).length
                + Integer.BYTES + Long.BYTES + Integer.BYTES;
        int maxPayloadBytes = Math.min(body.maxBytes(),
                ProtocolConstants.MAX_BODY_SIZE - responseOverhead);
        if (body.maxBytes() == 0) {
            return fetchResponse(request, body, metadata.topicName(),
                    body.offset(), new byte[0]);
        }

        List<FetchRecord> records = new ArrayList<>();
        int batchBytes = 0;
        long nextOffset = body.offset();
        for (int count = 0; count < FetchPayloadCodec.MAX_RECORDS; count++) {
            Optional<LogRecord> found =
                    broker.fetchRecord(body.topic(), body.partition(), nextOffset);
            if (found.isEmpty()) {
                break;
            }
            LogRecord logRecord = found.orElseThrow();
            FetchRecord record = new FetchRecord(logRecord.offset(),
                    logRecord.timestamp(), logRecord.payload());
            int recordBytes = FetchPayloadCodec.encodedRecordSize(record);
            int candidateBytes = records.isEmpty()
                    ? Integer.BYTES + recordBytes
                    : batchBytes + recordBytes;
            if (candidateBytes > maxPayloadBytes) {
                if (records.isEmpty()) {
                    return errorResponse(request, ErrorCode.INVALID_ARGUMENT);
                }
                break;
            }
            records.add(record);
            batchBytes = candidateBytes;
            nextOffset = Math.addExact(logRecord.offset(), 1L);
        }
        byte[] payload = FetchPayloadCodec.encode(records);
        return fetchResponse(request, body, metadata.topicName(), nextOffset, payload);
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

    private static ProtocolResponse fetchResponse(
            ProtocolRequest request, FetchRequest body, String topic,
            long nextOffset, byte[] payload) {
        return new ProtocolResponse(request.correlationId(),
                new FetchResponse(ErrorCode.NONE, topic, body.partition(),
                        nextOffset, payload));
    }

    private static ProtocolResponse errorResponse(
            ProtocolRequest request, ErrorCode errorCode) {
        if (request.body() instanceof FetchRequest body) {
            return new ProtocolResponse(request.correlationId(),
                    new FetchResponse(errorCode, body.topic(), body.partition(),
                            body.offset(), new byte[0]));
        }
        return ProtocolErrorResponses.forRequest(request, errorCode);
    }

    private static String responseTopicName(String topic) {
        return topic.length() <= 249 ? topic : "";
    }
}
