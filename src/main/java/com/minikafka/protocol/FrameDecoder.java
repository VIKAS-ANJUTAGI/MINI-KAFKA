package com.minikafka.protocol;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public final class FrameDecoder {
    private static final int INITIAL_BUFFER_CAPACITY = 16;
    private static final int RETAINED_BUFFER_LIMIT = 64 * 1024;
    private byte[] buffer = new byte[0];
    private int bufferedLength;

    public synchronized List<Frame> decode(byte[] data) throws ProtocolException {
        if (data == null) throw new MalformedFrameException("Input must not be null");
        List<Frame> frames = new ArrayList<>();
        int offset = 0;
        while (offset < data.length) {
            int needed;
            if (bufferedLength < ProtocolConstants.LENGTH_FIELD_SIZE) {
                needed = ProtocolConstants.LENGTH_FIELD_SIZE - bufferedLength;
            } else {
                int followingLength = readFollowingLength();
                validateFollowingLength(followingLength);
                needed = ProtocolConstants.LENGTH_FIELD_SIZE + followingLength - bufferedLength;
            }
            int copied = Math.min(needed, data.length - offset);
            ensureCapacity(bufferedLength + copied);
            System.arraycopy(data, offset, buffer, bufferedLength, copied);
            bufferedLength += copied;
            offset += copied;
            frames.addAll(drain());
        }
        return List.copyOf(frames);
    }

    public synchronized List<Frame> decode(byte[] data, int offset, int length) throws ProtocolException {
        if (data == null) throw new MalformedFrameException("Input must not be null");
        if (offset < 0 || length < 0 || offset > data.length || length > data.length - offset) {
            throw new MalformedFrameException("Invalid decode range");
        }
        return decode(Arrays.copyOfRange(data, offset, offset + length));
    }

    private List<Frame> drain() throws ProtocolException {
        List<Frame> frames = new ArrayList<>();
        while (bufferedLength >= ProtocolConstants.LENGTH_FIELD_SIZE) {
            int followingLength = readFollowingLength();
            validateFollowingLength(followingLength);
            int completeSize = ProtocolConstants.LENGTH_FIELD_SIZE + followingLength;
            if (bufferedLength < completeSize) {
                break;
            }
            ByteBuffer frameBuffer = ByteBuffer.wrap(buffer, 0, completeSize).order(ByteOrder.BIG_ENDIAN);
            frameBuffer.getInt();
            short version = frameBuffer.getShort();
            short apiKeyValue = frameBuffer.getShort();
            int correlationId = frameBuffer.getInt();
            int flags = frameBuffer.getInt();
            if (version != ProtocolConstants.VERSION) {
                throw new UnsupportedVersionException(version);
            }
            if ((flags & ~ProtocolConstants.FLAG_RESPONSE) != 0) {
                throw new MalformedFrameException("Unsupported frame flags: " + flags);
            }
            ApiKey apiKey;
            apiKey = ApiKey.fromWireValue(apiKeyValue);
            byte[] body = new byte[followingLength - ProtocolConstants.FOLLOWING_HEADER_SIZE];
            frameBuffer.get(body);
            frames.add(Frame.decoded(version, apiKey, correlationId, flags, body));
            bufferedLength = 0;
            if (buffer.length > RETAINED_BUFFER_LIMIT) {
                buffer = new byte[0];
            }
        }
        return frames;
    }

    private int readFollowingLength() {
        return ByteBuffer.wrap(buffer, 0, ProtocolConstants.LENGTH_FIELD_SIZE)
                .order(ByteOrder.BIG_ENDIAN).getInt();
    }

    private static void validateFollowingLength(int followingLength) throws MalformedFrameException {
        if (followingLength < ProtocolConstants.FOLLOWING_HEADER_SIZE) {
            throw new MalformedFrameException("Frame length is smaller than fixed header");
        }
        if (followingLength > ProtocolConstants.MAX_COMPLETE_FRAME_SIZE - ProtocolConstants.LENGTH_FIELD_SIZE) {
            throw new MalformedFrameException("Frame length exceeds maximum size");
        }
    }

    private void ensureCapacity(int requiredCapacity) throws MalformedFrameException {
        if (requiredCapacity > ProtocolConstants.MAX_COMPLETE_FRAME_SIZE) {
            throw new MalformedFrameException("Incomplete frame buffer exceeds maximum size");
        }
        if (requiredCapacity <= buffer.length) return;
        int newCapacity = Math.max(INITIAL_BUFFER_CAPACITY, buffer.length);
        while (newCapacity < requiredCapacity) {
            newCapacity = Math.min(ProtocolConstants.MAX_COMPLETE_FRAME_SIZE, newCapacity * 2);
        }
        buffer = Arrays.copyOf(buffer, newCapacity);
    }

    public synchronized void finish() throws MalformedFrameException {
        if (bufferedLength != 0) {
            throw new MalformedFrameException("Incomplete or trailing frame bytes");
        }
    }

    public synchronized int bufferedBytes() {
        return bufferedLength;
    }

    public synchronized void reset() {
        bufferedLength = 0;
        if (buffer.length > RETAINED_BUFFER_LIMIT) {
            buffer = new byte[0];
        }
    }
}
