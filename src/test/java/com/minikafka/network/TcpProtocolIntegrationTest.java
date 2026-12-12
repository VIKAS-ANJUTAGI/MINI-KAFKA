package com.minikafka.network;

import com.minikafka.protocol.ErrorCode;
import com.minikafka.protocol.FrameEncoder;
import com.minikafka.protocol.MalformedFrameException;
import com.minikafka.protocol.PingRequest;
import com.minikafka.protocol.PingResponse;
import com.minikafka.protocol.ProduceResponse;
import com.minikafka.protocol.ProduceRequest;
import com.minikafka.protocol.ProtocolRequest;
import com.minikafka.protocol.ProtocolResponse;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TcpProtocolIntegrationTest {
    @Test
    void persistentRoundTripAndCorrelation() throws Exception {
        try (TcpServer server = new TcpServer(new MockRequestHandler(),
                InetAddress.getLoopbackAddress(), 0, 20, 2_000)) {
            server.start();
            try (TcpClient client = new TcpClient(InetAddress.getLoopbackAddress(), server.port(), 2_000)) {
                ProtocolResponse first = client.send(new ProtocolRequest(101, new PingRequest()));
                ProtocolResponse second = client.send(new ProtocolRequest(202,
                        new ProduceRequest("events", 0, 100L, new byte[]{1, 2})));
                assertEquals(101, first.correlationId());
                assertEquals(ErrorCode.NONE, first.status());
                assertEquals(202, second.correlationId());
                assertEquals(ErrorCode.NONE, second.status());
            }
        }
    }

    @Test
    void concurrentClients() throws Exception {
        try (TcpServer server = new TcpServer(new PingRequestHandler(),
                InetAddress.getLoopbackAddress(), 0, 25, 2_000)) {
            server.start();
            try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<ProtocolResponse>> futures = new ArrayList<>();
                for (int i = 0; i < 25; i++) {
                    int correlation = i;
                    futures.add(pool.submit(() -> {
                        try (TcpClient client = new TcpClient(InetAddress.getLoopbackAddress(),
                                server.port(), 2_000)) {
                            return client.send(new ProtocolRequest(correlation, new PingRequest()));
                        }
                    }));
                }
                for (int i = 0; i < futures.size(); i++) {
                    ProtocolResponse response = futures.get(i).get();
                    assertEquals(i, response.correlationId());
                    assertEquals(ErrorCode.NONE, response.status());
                }
            }
        }
    }

    @Test
    void unsupportedOperationIsExplicit() throws Exception {
        try (TcpServer server = new TcpServer(new UnsupportedRequestHandler(),
                InetAddress.getLoopbackAddress(), 0, 10, 2_000)) {
            server.start();
            try (TcpClient client = new TcpClient(InetAddress.getLoopbackAddress(), server.port(), 2_000)) {
                ProtocolResponse response = client.send(
                        new ProtocolRequest(55, new PingRequest()));
                assertEquals(ErrorCode.UNSUPPORTED_OPERATION, response.status());
            }
        }
    }

    @Test
    void shutdownAndClientCleanup() throws Exception {
        TcpServer server = new TcpServer(new PingRequestHandler(),
                InetAddress.getLoopbackAddress(), 0, 10, 2_000);
        server.start();
        TcpClient client = new TcpClient(InetAddress.getLoopbackAddress(), server.port(), 2_000);
        assertTrue(client.isConnected());
        server.close();
        assertThrows(IOException.class,
                () -> client.send(new ProtocolRequest(1, new PingRequest())));
        client.close();
        assertFalse(client.isConnected());
    }

    @Test
    void clientRejectsMismatchedCorrelationId() throws Exception {
        try (ServerSocket fakeServer = new ServerSocket(0, 10, InetAddress.getLoopbackAddress());
             ExecutorService worker = Executors.newSingleThreadExecutor()) {
            Future<?> peer = worker.submit(() -> {
                try (var socket = fakeServer.accept()) {
                    DataInputStream input = new DataInputStream(socket.getInputStream());
                    DataOutputStream output = new DataOutputStream(socket.getOutputStream());
                    int length = input.readInt();
                    input.readNBytes(length);
                    output.write(FrameEncoder.encodeResponse(
                            new ProtocolResponse(999, new PingResponse(ErrorCode.NONE))));
                    output.flush();
                } catch (IOException | com.minikafka.protocol.MalformedFrameException exception) {
                    throw new RuntimeException(exception);
                }
            });
            try (TcpClient client = new TcpClient(InetAddress.getLoopbackAddress(), fakeServer.getLocalPort())) {
                assertThrows(MalformedFrameException.class,
                        () -> client.send(new ProtocolRequest(42, new PingRequest())));
            }
            peer.get();
        }
    }

    @Test
    void serverRejectsConnectionsBeyondConfiguredLimit() throws Exception {
        assertThrows(IllegalArgumentException.class,
                () -> new TcpServer(new PingRequestHandler(), InetAddress.getLoopbackAddress(),
                        0, TcpServer.MAX_CONNECTIONS + 1, 2_000));
        try (TcpServer server = new TcpServer(new PingRequestHandler(),
                InetAddress.getLoopbackAddress(), 0, 1, 2_000)) {
            server.start();
            try (TcpClient first = new TcpClient(InetAddress.getLoopbackAddress(), server.port(), 2_000)) {
                assertEquals(ErrorCode.NONE,
                        first.send(new ProtocolRequest(1, new PingRequest())).status());
                try (TcpClient second = new TcpClient(InetAddress.getLoopbackAddress(), server.port(), 2_000)) {
                    assertThrows(IOException.class,
                            () -> second.send(new ProtocolRequest(2, new PingRequest())));
                }
            }
        }
    }

    @Test
    void handlerFailuresAndMismatchedResponsesBecomeInternalErrors() throws Exception {
        java.util.concurrent.atomic.AtomicInteger calls = new java.util.concurrent.atomic.AtomicInteger();
        RequestHandler handler = request -> {
            if (calls.getAndIncrement() == 0) {
                return new ProtocolResponse(request.correlationId() + 1,
                        new PingResponse(ErrorCode.NONE));
            }
            throw new IllegalStateException("simulated handler failure");
        };
        try (TcpServer server = new TcpServer(handler,
                InetAddress.getLoopbackAddress(), 0, 2, 2_000)) {
            server.start();
            try (TcpClient client = new TcpClient(InetAddress.getLoopbackAddress(), server.port(), 2_000)) {
                ProtocolResponse mismatch = client.send(new ProtocolRequest(7, new PingRequest()));
                ProtocolResponse failure = client.send(new ProtocolRequest(8, new PingRequest()));
                assertEquals(7, mismatch.correlationId());
                assertEquals(ErrorCode.INTERNAL_ERROR, mismatch.status());
                assertEquals(8, failure.correlationId());
                assertEquals(ErrorCode.INTERNAL_ERROR, failure.status());
            }
        }
    }

    @Test
    void clientClosesUnusableConnectionAfterReadTimeout() throws Exception {
        try (ServerSocket fakeServer = new ServerSocket(0, 10, InetAddress.getLoopbackAddress());
             ExecutorService worker = Executors.newSingleThreadExecutor()) {
            Future<Boolean> peer = worker.submit(() -> {
                try (var socket = fakeServer.accept()) {
                    socket.setSoTimeout(2_000);
                    DataInputStream input = new DataInputStream(socket.getInputStream());
                    int length = input.readInt();
                    input.readNBytes(length);
                    return input.read() == -1;
                }
            });
            try (TcpClient client = new TcpClient(InetAddress.getLoopbackAddress(),
                    fakeServer.getLocalPort(), 100)) {
                assertThrows(SocketTimeoutException.class,
                        () -> client.send(new ProtocolRequest(6, new PingRequest())));
                assertFalse(client.isConnected());
                assertThrows(IOException.class,
                        () -> client.send(new ProtocolRequest(7, new PingRequest())));
            }
            assertTrue(peer.get());
        }
    }

    @Test
    void clientRejectsMismatchedApiKey() throws Exception {
        try (ServerSocket fakeServer = new ServerSocket(0, 10, InetAddress.getLoopbackAddress());
             ExecutorService worker = Executors.newSingleThreadExecutor()) {
            Future<?> peer = worker.submit(() -> {
                try (var socket = fakeServer.accept()) {
                    DataInputStream input = new DataInputStream(socket.getInputStream());
                    DataOutputStream output = new DataOutputStream(socket.getOutputStream());
                    int length = input.readInt();
                    input.readNBytes(length);
                    output.write(FrameEncoder.encodeResponse(
                            new ProtocolResponse(42, new ProduceResponse(ErrorCode.NONE, 0L))));
                    output.flush();
                } catch (IOException | com.minikafka.protocol.MalformedFrameException exception) {
                    throw new RuntimeException(exception);
                }
            });
            try (TcpClient client = new TcpClient(InetAddress.getLoopbackAddress(), fakeServer.getLocalPort())) {
                assertThrows(MalformedFrameException.class,
                        () -> client.send(new ProtocolRequest(42, new PingRequest())));
            }
            peer.get();
        }
    }
}
