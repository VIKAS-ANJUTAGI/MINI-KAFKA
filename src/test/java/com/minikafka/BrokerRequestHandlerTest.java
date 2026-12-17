package com.minikafka;

import com.minikafka.network.BrokerRequestHandler;
import com.minikafka.network.TcpClient;
import com.minikafka.network.TcpServer;
import com.minikafka.protocol.CreateTopicRequest;
import com.minikafka.protocol.CreateTopicResponse;
import com.minikafka.protocol.ErrorCode;
import com.minikafka.protocol.FetchRequest;
import com.minikafka.protocol.FetchPayloadCodec;
import com.minikafka.protocol.FetchResponse;
import com.minikafka.protocol.MetadataRequest;
import com.minikafka.protocol.MetadataResponse;
import com.minikafka.protocol.PingRequest;
import com.minikafka.protocol.PingResponse;
import com.minikafka.protocol.ProduceRequest;
import com.minikafka.protocol.ProduceResponse;
import com.minikafka.protocol.ProtocolRequest;
import com.minikafka.protocol.ProtocolResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class BrokerRequestHandlerTest {
    @TempDir
    Path directory;

    @Test
    void handlesBrokerRequestsOverTcpAndRecoversMetadataAfterRestart() throws Exception {
        try (BrokerService broker = new BrokerService(directory);
             TcpServer server = new TcpServer(new BrokerRequestHandler(broker),
                     InetAddress.getLoopbackAddress(), 0, 10, 2_000)) {
            server.start();
            try (TcpClient client = new TcpClient(
                    InetAddress.getLoopbackAddress(), server.port(), 2_000)) {
                ProtocolResponse ping = send(client, 11, new PingRequest());
                assertEquals(11, ping.correlationId());
                assertEquals(ErrorCode.NONE, ping.status());
                assertInstanceOf(PingResponse.class, ping.body());

                ProtocolResponse created = send(client, 12,
                        new CreateTopicRequest("orders", 2, 1));
                assertEquals(12, created.correlationId());
                assertEquals(ErrorCode.NONE, created.status());
                assertEquals(new CreateTopicResponse(ErrorCode.NONE, "orders", 2),
                        created.body());
                assertEquals(ErrorCode.NONE,
                        send(client, 13, new CreateTopicRequest("payments", 3, 1)).status());

                byte[] binaryPayload = {0, 1, (byte) 0x80, (byte) 0xff};
                ProtocolResponse produced = send(client, 26,
                        new ProduceRequest("orders", 1, 100L, binaryPayload));
                assertEquals(26, produced.correlationId());
                assertEquals(ErrorCode.NONE, produced.status());
                assertEquals(0L, ((ProduceResponse) produced.body()).baseOffset());
                assertEquals(1L, ((ProduceResponse) send(client, 27,
                        new ProduceRequest("orders", 1, 101L, new byte[]{2})).body())
                        .baseOffset());

                FetchResponse fetched = (FetchResponse) send(client, 28,
                        new FetchRequest("orders", 1, 0L, 1_000)).body();
                assertEquals(ErrorCode.NONE, fetched.status());
                assertEquals(2L, fetched.nextOffset());
                assertEquals(List.of(
                                new com.minikafka.protocol.FetchRecord(0, 100L, binaryPayload),
                                new com.minikafka.protocol.FetchRecord(1, 101L, new byte[]{2})),
                        fetched.records());
                FetchResponse empty = (FetchResponse) send(client, 29,
                        new FetchRequest("orders", 0, 0L, 1_000)).body();
                assertEquals(ErrorCode.NONE, empty.status());
                assertEquals(0L, empty.nextOffset());
                assertEquals(0, empty.payload().length);
                FetchResponse beyondEnd = (FetchResponse) send(client, 30,
                        new FetchRequest("orders", 1, 100L, 1_000)).body();
                assertEquals(ErrorCode.NONE, beyondEnd.status());
                assertEquals(100L, beyondEnd.nextOffset());
                assertEquals(0, beyondEnd.records().size());
                assertEquals(ErrorCode.NONE, send(client, 34,
                        new FetchRequest("orders", 1, 0L, 0)).status());

                ProtocolResponse metadata = send(client, 14, new MetadataRequest(List.of()));
                assertEquals(14, metadata.correlationId());
                MetadataResponse allTopics = (MetadataResponse) metadata.body();
                assertEquals(ErrorCode.NONE, allTopics.status());
                assertEquals(List.of(
                                new MetadataResponse.TopicMetadata("orders", 2, ErrorCode.NONE),
                                new MetadataResponse.TopicMetadata("payments", 3, ErrorCode.NONE)),
                        allTopics.topics());

                ProtocolResponse duplicate = send(client, 15,
                        new CreateTopicRequest("orders", 2, 1));
                assertEquals(ErrorCode.INVALID_ARGUMENT, duplicate.status());
                assertEquals(ErrorCode.INVALID_ARGUMENT, send(client, 16,
                        new CreateTopicRequest("../unsafe", 1, 1)).status());
                assertEquals(ErrorCode.INVALID_ARGUMENT, send(client, 17,
                        new CreateTopicRequest("invalid-count", 0, 1)).status());
                assertEquals(ErrorCode.INVALID_ARGUMENT, send(client, 18,
                        new CreateTopicRequest("invalid-replication", 1, 0)).status());
                assertEquals(ErrorCode.UNSUPPORTED_OPERATION, send(client, 19,
                        new CreateTopicRequest("replicated", 1, 2)).status());

                MetadataResponse unknown = (MetadataResponse) send(client, 20,
                        new MetadataRequest(List.of("missing"))).body();
                assertEquals(ErrorCode.NONE, unknown.status());
                assertEquals(ErrorCode.UNKNOWN_TOPIC, unknown.topics().getFirst().status());
                MetadataResponse invalid = (MetadataResponse) send(client, 21,
                        new MetadataRequest(List.of("../bad"))).body();
                assertEquals(ErrorCode.INVALID_ARGUMENT,
                        invalid.topics().getFirst().status());

                ProtocolResponse invalidProduce = send(client, 22,
                        new ProduceRequest("orders", 4, 1L, new byte[]{1}));
                assertEquals(ErrorCode.INVALID_ARGUMENT, invalidProduce.status());
                assertEquals(ErrorCode.INVALID_ARGUMENT, send(client, 35,
                        new ProduceRequest("orders", 0, 1L,
                                new byte[PartitionLog.DEFAULT_MAX_RECORD_SIZE])).status());
                ProduceResponse validProduce = (ProduceResponse) send(client, 36,
                        new ProduceRequest("orders", 0, 1L, new byte[]{1})).body();
                assertEquals(ErrorCode.NONE, validProduce.status());
                assertEquals(0L, validProduce.baseOffset());
                ProtocolResponse unknownFetch = send(client, 23,
                        new FetchRequest("missing", 0, 0L, 100));
                assertEquals(ErrorCode.UNKNOWN_TOPIC, unknownFetch.status());
                assertEquals(ErrorCode.INVALID_ARGUMENT, send(client, 37,
                        new FetchRequest("orders", 2, 0L, 100)).status());

                broker.close();
                ProtocolResponse afterClose = send(client, 24, new PingRequest());
                assertEquals(24, afterClose.correlationId());
                assertEquals(ErrorCode.INTERNAL_ERROR, afterClose.status());
            }
        }

        try (BrokerService broker = new BrokerService(directory);
             TcpServer server = new TcpServer(new BrokerRequestHandler(broker),
                     InetAddress.getLoopbackAddress(), 0, 10, 2_000)) {
            server.start();
            try (TcpClient client = new TcpClient(
                    InetAddress.getLoopbackAddress(), server.port(), 2_000)) {
                MetadataResponse recovered = (MetadataResponse) send(client, 25,
                        new MetadataRequest(List.of())).body();
                assertEquals(List.of("orders", "payments"),
                        recovered.topics().stream()
                                .map(MetadataResponse.TopicMetadata::topic).toList());
                assertEquals(List.of(2, 3), recovered.topics().stream()
                        .map(MetadataResponse.TopicMetadata::partitionCount).toList());
                FetchResponse recoveredRecords = (FetchResponse) send(client, 38,
                        new FetchRequest("orders", 1, 0L, 1_000)).body();
                assertEquals(List.of(
                                new com.minikafka.protocol.FetchRecord(
                                        0, 100L, new byte[]{0, 1, (byte) 0x80, (byte) 0xff}),
                                new com.minikafka.protocol.FetchRecord(1, 101L, new byte[]{2})),
                        recoveredRecords.records());
            }
        }
    }

    @Test
    void mapsStorageAndLifecycleFailuresWithoutLeakingDetails() throws IOException {
        AtomicBoolean failInitialize = new AtomicBoolean(true);
        AppendIO io = new AppendIO() {
            @Override
            void initialize(LogSegment segment) throws IOException {
                if (failInitialize.get()) {
                    throw new IOException("private storage detail");
                }
                super.initialize(segment);
            }
        };
        BrokerService broker = new BrokerService(directory, io);
        BrokerRequestHandler handler = new BrokerRequestHandler(broker);

        ProtocolResponse failure = handler.handle(new ProtocolRequest(31,
                new CreateTopicRequest("storage-failure", 1, 1)));
        assertEquals(31, failure.correlationId());
        assertEquals(ErrorCode.INTERNAL_ERROR, failure.status());
        assertEquals("", ((CreateTopicResponse) failure.body()).topic());

        failInitialize.set(false);
        assertEquals(ErrorCode.NONE, handler.handle(new ProtocolRequest(32,
                new CreateTopicRequest("recovered", 1, 1))).status());
        broker.close();
        ProtocolResponse closed = handler.handle(new ProtocolRequest(33, new PingRequest()));
        assertEquals(33, closed.correlationId());
        assertEquals(ErrorCode.INTERNAL_ERROR, closed.status());
    }

    @Test
    void mapsUncertainAppendAndRequiresRecoveryBeforeAnotherWrite() throws Exception {
        AtomicBoolean failSync = new AtomicBoolean(false);
        AppendIO io = new AppendIO() {
            @Override
            void sync(LogSegment segment) throws IOException {
                super.sync(segment);
                if (failSync.getAndSet(false)) {
                    throw new IOException("injected uncertain sync");
                }
            }
        };
        BrokerService broker = new BrokerService(directory, io);
        broker.createTopic("uncertain", 1);
        BrokerRequestHandler handler = new BrokerRequestHandler(broker);
        failSync.set(true);

        ProtocolResponse uncertain = handler.handle(new ProtocolRequest(41,
                new ProduceRequest("uncertain", 0, 10L, new byte[]{7, 0, (byte) 255})));
        assertEquals(ErrorCode.INTERNAL_ERROR, uncertain.status());
        assertEquals(0L, ((ProduceResponse) uncertain.body()).baseOffset());
        ProtocolResponse fenced = handler.handle(new ProtocolRequest(42,
                new ProduceRequest("uncertain", 0, 11L, new byte[]{8})));
        assertEquals(ErrorCode.INTERNAL_ERROR, fenced.status());

        broker.close();
        try (BrokerService recovered = new BrokerService(directory)) {
            BrokerRequestHandler recoveredHandler = new BrokerRequestHandler(recovered);
            FetchResponse records = (FetchResponse) recoveredHandler.handle(
                    new ProtocolRequest(43,
                            new FetchRequest("uncertain", 0, 0L, 100))).body();
            assertEquals(List.of(new com.minikafka.protocol.FetchRecord(
                    0, 10L, new byte[]{7, 0, (byte) 255})), records.records());
            assertEquals(1L, records.nextOffset());
        }
    }

    @Test
    void fetchHonorsByteAndRecordCountLimitsWithoutSkippingRecords() throws Exception {
        try (BrokerService broker = new BrokerService(directory)) {
            broker.createTopic("bounded", 1);
            for (int i = 0; i < FetchPayloadCodec.MAX_RECORDS + 1; i++) {
                assertEquals(i, broker.produce(
                        "bounded", 0, new byte[]{(byte) i}, 10L).offset());
            }
            BrokerRequestHandler handler = new BrokerRequestHandler(broker);
            FetchResponse first = (FetchResponse) handler.handle(new ProtocolRequest(51,
                    new FetchRequest("bounded", 0, 0L,
                            com.minikafka.protocol.ProtocolConstants.MAX_BODY_SIZE))).body();
            assertEquals(FetchPayloadCodec.MAX_RECORDS, first.records().size());
            assertEquals(FetchPayloadCodec.MAX_RECORDS, first.nextOffset());
            FetchResponse last = (FetchResponse) handler.handle(new ProtocolRequest(52,
                    new FetchRequest("bounded", 0, first.nextOffset(),
                            com.minikafka.protocol.ProtocolConstants.MAX_BODY_SIZE))).body();
            assertEquals(1, last.records().size());
            assertEquals(FetchPayloadCodec.MAX_RECORDS + 1L, last.nextOffset());

            broker.createTopic("byte-limit", 1);
            broker.produce("byte-limit", 0, new byte[10], 10L);
            broker.produce("byte-limit", 0, new byte[10], 11L);
            FetchResponse limited = (FetchResponse) handler.handle(new ProtocolRequest(53,
                    new FetchRequest("byte-limit", 0, 0L, 50))).body();
            assertEquals(1, limited.records().size());
            assertEquals(1L, limited.nextOffset());
            assertTrue(limited.payload().length <= 50);
            assertTrue(com.minikafka.protocol.FrameEncoder.encodeResponse(
                    new ProtocolResponse(53, limited)).length
                    <= com.minikafka.protocol.ProtocolConstants.MAX_COMPLETE_FRAME_SIZE);
            FetchResponse tooSmall = (FetchResponse) handler.handle(new ProtocolRequest(54,
                    new FetchRequest("byte-limit", 0, 1L, 20))).body();
            assertEquals(ErrorCode.INVALID_ARGUMENT, tooSmall.status());
            assertEquals(1L, tooSmall.nextOffset());
        }
    }

    private static ProtocolResponse send(
            TcpClient client, int correlationId,
            com.minikafka.protocol.RequestBody body) throws Exception {
        return client.send(new ProtocolRequest(correlationId, body));
    }
}
