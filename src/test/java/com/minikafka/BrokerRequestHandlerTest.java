package com.minikafka;

import com.minikafka.network.BrokerRequestHandler;
import com.minikafka.network.TcpClient;
import com.minikafka.network.TcpServer;
import com.minikafka.protocol.CreateTopicRequest;
import com.minikafka.protocol.CreateTopicResponse;
import com.minikafka.protocol.ErrorCode;
import com.minikafka.protocol.FetchRequest;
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

                assertEquals(ErrorCode.UNSUPPORTED_OPERATION, send(client, 22,
                        new ProduceRequest("orders", 0, 1L, new byte[]{1})).status());
                assertEquals(ErrorCode.UNSUPPORTED_OPERATION, send(client, 23,
                        new FetchRequest("orders", 0, 0L, 100)).status());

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

    private static ProtocolResponse send(
            TcpClient client, int correlationId,
            com.minikafka.protocol.RequestBody body) throws Exception {
        return client.send(new ProtocolRequest(correlationId, body));
    }
}
