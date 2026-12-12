package com.minikafka.network;

import com.minikafka.protocol.ApiKey;
import com.minikafka.protocol.Frame;
import com.minikafka.protocol.FrameEncoder;
import com.minikafka.protocol.MalformedFrameException;
import com.minikafka.protocol.ProtocolConstants;
import com.minikafka.protocol.ProtocolCodec;
import com.minikafka.protocol.ProtocolRequest;
import com.minikafka.protocol.ProtocolResponse;
import com.minikafka.protocol.UnsupportedVersionException;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Persistent TCP client. Concurrent send calls are serialized so each response is
 * matched to its request; close terminates the underlying connection.
 */
public final class TcpClient implements AutoCloseable {
    private final Socket socket;
    private final DataInputStream input;
    private final DataOutputStream output;
    private final ReentrantLock sendLock = new ReentrantLock();

    public TcpClient(InetAddress address, int port) throws IOException {
        this(address, port, 30_000);
    }

    public TcpClient(InetAddress address, int port, int timeoutMillis) throws IOException {
        if (address == null) throw new IllegalArgumentException("address must not be null");
        if (port < 1 || port > 65535) throw new IllegalArgumentException("Invalid port");
        if (timeoutMillis < 0) throw new IllegalArgumentException("timeoutMillis must be nonnegative");
        Socket candidate = new Socket();
        try {
            candidate.connect(new InetSocketAddress(address, port), timeoutMillis);
            candidate.setSoTimeout(timeoutMillis);
            candidate.setOption(StandardSocketOptions.TCP_NODELAY, true);
            DataInputStream candidateInput = new DataInputStream(candidate.getInputStream());
            DataOutputStream candidateOutput = new DataOutputStream(candidate.getOutputStream());
            socket = candidate;
            input = candidateInput;
            output = candidateOutput;
        } catch (IOException exception) {
            try {
                candidate.close();
            } catch (IOException closeException) {
                exception.addSuppressed(closeException);
            }
            throw exception;
        }
    }

    public ProtocolResponse send(ProtocolRequest request)
            throws IOException, com.minikafka.protocol.ProtocolException {
        if (request == null) throw new IllegalArgumentException("request must not be null");
        sendLock.lock();
        try {
            byte[] encoded = FrameEncoder.encodeRequest(request);
            try {
                if (socket.isClosed()) throw new IOException("Client connection is closed");
                output.write(encoded);
                output.flush();
                byte[] fixed = new byte[4];
                input.readFully(fixed);
                int followingLength = ByteBuffer.wrap(fixed).order(ByteOrder.BIG_ENDIAN).getInt();
                if (followingLength < ProtocolConstants.FOLLOWING_HEADER_SIZE) {
                    throw new MalformedFrameException("Frame length is smaller than fixed header");
                }
                if (followingLength > ProtocolConstants.MAX_COMPLETE_FRAME_SIZE - 4) {
                    throw new MalformedFrameException("Frame exceeds maximum size");
                }
                byte[] rest = new byte[followingLength];
                input.readFully(rest);
                ByteBuffer frameBuffer = ByteBuffer.wrap(rest).order(ByteOrder.BIG_ENDIAN);
                short version = frameBuffer.getShort();
                short apiKeyValue = frameBuffer.getShort();
                int correlationId = frameBuffer.getInt();
                int flags = frameBuffer.getInt();
                if (version != ProtocolConstants.VERSION) throw new UnsupportedVersionException(version);
                if ((flags & ~ProtocolConstants.FLAG_RESPONSE) != 0
                        || (flags & ProtocolConstants.FLAG_RESPONSE) == 0) {
                    throw new MalformedFrameException("Invalid response flags: " + flags);
                }
                ApiKey apiKey = ApiKey.fromWireValue(apiKeyValue);
                if (correlationId != request.correlationId()) {
                    throw new MalformedFrameException("Response correlation ID does not match request");
                }
                if (apiKey != request.apiKey()) {
                    throw new MalformedFrameException("Response API key does not match request");
                }
                byte[] body = new byte[followingLength - ProtocolConstants.FOLLOWING_HEADER_SIZE];
                frameBuffer.get(body);
                Frame frame = new Frame(version, apiKey, correlationId, flags, body);
                return ProtocolCodec.decodeResponse(frame);
            } catch (IOException | com.minikafka.protocol.ProtocolException exception) {
                try {
                    socket.close();
                } catch (IOException closeException) {
                    exception.addSuppressed(closeException);
                }
                throw exception;
            }
        } finally {
            sendLock.unlock();
        }
    }

    public boolean isConnected() {
        return socket.isConnected() && !socket.isClosed();
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
