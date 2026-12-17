package com.minikafka.network;

import com.minikafka.protocol.Frame;
import com.minikafka.protocol.FrameDecoder;
import com.minikafka.protocol.FrameEncoder;
import com.minikafka.protocol.ProtocolCodec;
import com.minikafka.protocol.ProtocolConstants;
import com.minikafka.protocol.ProtocolRequest;
import com.minikafka.protocol.ProtocolResponse;
import com.minikafka.protocol.ErrorCode;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.StandardSocketOptions;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * One-shot TCP server. It binds to loopback and an ephemeral port by default.
 * Requests are handled sequentially per connection and concurrently across clients.
 * Closing the server closes active sockets and waits up to five seconds for workers.
 */
public final class TcpServer implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(TcpServer.class.getName());
    public static final int MAX_CONNECTIONS = 25;
    private final RequestHandler handler;
    private final InetAddress bindAddress;
    private final int port;
    private final int maxConnections;
    private final int socketTimeoutMillis;
    private final Semaphore connectionSlots;
    private final ExecutorService connectionExecutor =
            java.util.concurrent.Executors.newThreadPerTaskExecutor(
                    Thread.ofVirtual().name("minikafka-server-", 0).factory());
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Set<Socket> activeConnections = ConcurrentHashMap.newKeySet();
    private volatile ServerSocket serverSocket;
    private volatile Thread acceptThread;

    public TcpServer(RequestHandler handler) {
        this(handler, InetAddress.getLoopbackAddress(), 0, MAX_CONNECTIONS, 30_000);
    }

    public TcpServer(RequestHandler handler, InetAddress bindAddress, int port,
                     int maxConnections, int socketTimeoutMillis) {
        if (handler == null) throw new IllegalArgumentException("handler must not be null");
        if (bindAddress == null) throw new IllegalArgumentException("bindAddress must not be null");
        if (port < 0 || port > 65535) throw new IllegalArgumentException("Invalid port");
        if (maxConnections <= 0 || maxConnections > MAX_CONNECTIONS) {
            throw new IllegalArgumentException("maxConnections must be between 1 and " + MAX_CONNECTIONS);
        }
        if (socketTimeoutMillis < 0) throw new IllegalArgumentException("socketTimeoutMillis must be nonnegative");
        this.handler = handler;
        this.bindAddress = bindAddress;
        this.port = port;
        this.maxConnections = maxConnections;
        this.socketTimeoutMillis = socketTimeoutMillis;
        this.connectionSlots = new Semaphore(maxConnections, true);
    }

    public synchronized TcpServer start() throws IOException {
        if (closed.get()) throw new IllegalStateException("Server has been closed");
        if (started.compareAndSet(false, true)) {
            ServerSocket socket = new ServerSocket();
            try {
                socket.setReuseAddress(true);
                socket.bind(new InetSocketAddress(bindAddress, port));
            } catch (IOException exception) {
                started.set(false);
                try {
                    socket.close();
                } catch (IOException closeException) {
                    exception.addSuppressed(closeException);
                }
                throw exception;
            }
            serverSocket = socket;
            acceptThread = Thread.ofVirtual().name("minikafka-accept").start(this::acceptLoop);
        }
        return this;
    }

    public int port() {
        ServerSocket socket = serverSocket;
        if (socket == null) throw new IllegalStateException("Server is not started");
        return socket.getLocalPort();
    }

    private void acceptLoop() {
        ServerSocket socket = serverSocket;
        while (!Thread.currentThread().isInterrupted() && !socket.isClosed()) {
            try {
                Socket client = socket.accept();
                if (!connectionSlots.tryAcquire()) {
                    client.close();
                    continue;
                }
                activeConnections.add(client);
                try {
                    connectionExecutor.submit(() -> {
                        try {
                            handleConnection(client);
                        } finally {
                            activeConnections.remove(client);
                            connectionSlots.release();
                            try {
                                client.close();
                            } catch (IOException exception) {
                                LOGGER.log(Level.FINE, "Failed to close client socket", exception);
                            }
                        }
                    });
                } catch (RejectedExecutionException exception) {
                    activeConnections.remove(client);
                    connectionSlots.release();
                    client.close();
                    break;
                }
            } catch (IOException exception) {
                if (!socket.isClosed()) {
                    LOGGER.log(Level.WARNING, "TCP accept failed", exception);
                }
                break;
            }
        }
    }

    private void handleConnection(Socket socket) {
        try {
            socket.setSoTimeout(socketTimeoutMillis);
            socket.setOption(StandardSocketOptions.TCP_NODELAY, true);
            DataInputStream input = new DataInputStream(socket.getInputStream());
            DataOutputStream output = new DataOutputStream(socket.getOutputStream());
            FrameDecoder decoder = new FrameDecoder();
            byte[] readBuffer = new byte[8192];
            while (!socket.isClosed() && started.get()) {
                int read = input.read(readBuffer);
                if (read < 0) break;
                for (Frame frame : decoder.decode(readBuffer, 0, read)) {
                    ProtocolRequest request = ProtocolCodec.decodeRequest(frame);
                    ProtocolResponse response;
                    try {
                        response = handler.handle(request);
                    } catch (RuntimeException exception) {
                        LOGGER.log(Level.SEVERE, "Request handler failed", exception);
                        response = ProtocolErrorResponses.forRequest(request, ErrorCode.INTERNAL_ERROR);
                    }
                    if (response == null
                            || response.correlationId() != request.correlationId()
                            || response.apiKey() != request.apiKey()
                            || response.flags() != ProtocolConstants.FLAG_RESPONSE) {
                        LOGGER.severe("Request handler returned a mismatched response; sending INTERNAL_ERROR");
                        response = ProtocolErrorResponses.forRequest(request, ErrorCode.INTERNAL_ERROR);
                    }
                    byte[] encoded;
                    try {
                        encoded = FrameEncoder.encodeResponse(response);
                    } catch (com.minikafka.protocol.ProtocolException exception) {
                        LOGGER.log(Level.SEVERE, "Request handler returned an unencodable response", exception);
                        encoded = FrameEncoder.encodeResponse(
                                ProtocolErrorResponses.forRequest(request, ErrorCode.INTERNAL_ERROR));
                    }
                    output.write(encoded);
                    output.flush();
                }
            }
            decoder.finish();
        } catch (IOException exception) {
            LOGGER.log(Level.FINE, "TCP connection closed after I/O failure", exception);
        } catch (com.minikafka.protocol.ProtocolException exception) {
            LOGGER.log(Level.WARNING, "Malformed protocol input; closing connection", exception);
        } catch (RuntimeException exception) {
            LOGGER.log(Level.SEVERE, "Request handler failed; closing connection", exception);
        } finally {
            try {
                socket.close();
            } catch (IOException exception) {
                LOGGER.log(Level.FINE, "Failed to close client socket", exception);
            }
        }
    }

    @Override
    public synchronized void close() {
        if (!closed.compareAndSet(false, true)) return;
        started.set(false);
        ServerSocket socket = serverSocket;
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException exception) {
                LOGGER.log(Level.FINE, "Failed to close server socket", exception);
            }
        }
        Thread thread = acceptThread;
        if (thread != null) {
            thread.interrupt();
            try {
                thread.join(5_000);
                if (thread.isAlive()) LOGGER.warning("TCP accept thread did not terminate within 5 seconds");
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
        for (Socket connection : activeConnections) {
            try {
                connection.close();
            } catch (IOException exception) {
                LOGGER.log(Level.FINE, "Failed to close client socket", exception);
            }
        }
        connectionExecutor.shutdownNow();
        try {
            if (!connectionExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                LOGGER.warning("TCP connection executor did not terminate within 5 seconds");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }
}
