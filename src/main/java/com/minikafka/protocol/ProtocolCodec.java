package com.minikafka.protocol;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public final class ProtocolCodec {
    private ProtocolCodec() {
    }

    public static byte[] encodeRequestBody(RequestBody body) throws MalformedFrameException {
        if (body == null) throw new IllegalArgumentException("body must not be null");
        return switch (body) {
            case PingRequest ignored -> new byte[0];
            case ProduceRequest request -> encodeProduceRequest(request);
            case FetchRequest request -> encodeFetchRequest(request);
            case MetadataRequest request -> encodeMetadataRequest(request);
            case CreateTopicRequest request -> encodeCreateTopicRequest(request);
            default -> throw new MalformedFrameException("Unsupported request body: " + body.getClass().getName());
        };
    }

    public static byte[] encodeResponseBody(ResponseBody body) throws MalformedFrameException {
        if (body == null) throw new IllegalArgumentException("body must not be null");
        return switch (body) {
            case PingResponse response -> encodeStatusOnly(response.status());
            case ProduceResponse response -> encodeProduceResponse(response);
            case FetchResponse response -> encodeFetchResponse(response);
            case MetadataResponse response -> encodeMetadataResponse(response);
            case CreateTopicResponse response -> encodeCreateTopicResponse(response);
            default -> throw new MalformedFrameException("Unsupported response body: " + body.getClass().getName());
        };
    }

    public static ProtocolRequest decodeRequest(Frame frame) throws ProtocolException {
        if (frame == null) throw new IllegalArgumentException("frame must not be null");
        if ((frame.flags() & ProtocolConstants.FLAG_RESPONSE) != 0) {
            throw new MalformedFrameException("Request frame has response flag set");
        }
        Reader reader = new Reader(frame.bodyView());
        try {
            RequestBody body = switch (frame.apiKey()) {
                case PING -> {
                    reader.requireFinished();
                    yield new PingRequest();
                }
                case PRODUCE -> ProduceRequest.decoded(reader.readString(), reader.readInt(),
                        reader.readLong(), reader.readBytes());
                case FETCH -> new FetchRequest(reader.readString(), reader.readInt(),
                        reader.readLong(), reader.readInt());
                case METADATA -> {
                    int count = reader.readUnsignedShort();
                    if (count > ProtocolConstants.MAX_TOPIC_COUNT) {
                        throw new MalformedFrameException("Metadata topic count exceeds limit");
                    }
                    List<String> topics = new ArrayList<>(count);
                    for (int i = 0; i < count; i++) {
                        topics.add(reader.readString());
                    }
                    yield new MetadataRequest(topics);
                }
                case CREATE_TOPIC -> new CreateTopicRequest(reader.readString(),
                        reader.readInt(), reader.readInt());
            };
            reader.requireFinished();
            return new ProtocolRequest(frame.version(), frame.correlationId(), frame.flags(), body);
        } catch (IllegalArgumentException exception) {
            throw new MalformedFrameException("Invalid request body fields", exception);
        }
    }

    public static ProtocolResponse decodeResponse(Frame frame) throws ProtocolException {
        if (frame == null) throw new IllegalArgumentException("frame must not be null");
        if ((frame.flags() & ProtocolConstants.FLAG_RESPONSE) == 0) {
            throw new MalformedFrameException("Response frame does not have response flag set");
        }
        Reader reader = new Reader(frame.bodyView());
        try {
            ErrorCode status = reader.readErrorCode();
            ResponseBody body = switch (frame.apiKey()) {
                case PING -> {
                    reader.requireFinished();
                    yield new PingResponse(status);
                }
                case PRODUCE -> new ProduceResponse(status, reader.readLong());
                case FETCH -> FetchResponse.decoded(status, reader.readString(), reader.readInt(),
                        reader.readLong(), reader.readBytes());
                case METADATA -> {
                    int count = reader.readUnsignedShort();
                    if (count > ProtocolConstants.MAX_TOPIC_COUNT) {
                        throw new MalformedFrameException("Metadata topic count exceeds limit");
                    }
                    List<MetadataResponse.TopicMetadata> topics = new ArrayList<>(count);
                    for (int i = 0; i < count; i++) {
                        topics.add(new MetadataResponse.TopicMetadata(reader.readString(),
                                reader.readInt(), reader.readErrorCode()));
                    }
                    yield new MetadataResponse(status, topics);
                }
                case CREATE_TOPIC -> new CreateTopicResponse(status, reader.readString(), reader.readInt());
            };
            reader.requireFinished();
            return new ProtocolResponse(frame.version(), frame.correlationId(), frame.flags(), body);
        } catch (IllegalArgumentException exception) {
            throw new MalformedFrameException("Invalid response body fields", exception);
        }
    }

    private static byte[] encodeProduceRequest(ProduceRequest request) throws MalformedFrameException {
        Writer writer = new Writer();
        writer.writeString(request.topic());
        writer.writeInt(request.partition());
        writer.writeLong(request.timestamp());
        writer.writeBytes(request.payloadView());
        return writer.toByteArray();
    }

    private static byte[] encodeFetchRequest(FetchRequest request) throws MalformedFrameException {
        Writer writer = new Writer();
        writer.writeString(request.topic());
        writer.writeInt(request.partition());
        writer.writeLong(request.offset());
        writer.writeInt(request.maxBytes());
        return writer.toByteArray();
    }

    private static byte[] encodeMetadataRequest(MetadataRequest request) throws MalformedFrameException {
        Writer writer = new Writer();
        writer.writeUnsignedShort(request.topics().size());
        for (String topic : request.topics()) {
            writer.writeString(topic);
        }
        return writer.toByteArray();
    }

    private static byte[] encodeCreateTopicRequest(CreateTopicRequest request) throws MalformedFrameException {
        Writer writer = new Writer();
        writer.writeString(request.topic());
        writer.writeInt(request.partitionCount());
        writer.writeInt(request.replicationFactor());
        return writer.toByteArray();
    }

    private static byte[] encodeStatusOnly(ErrorCode status) throws MalformedFrameException {
        Writer writer = new Writer();
        writer.writeErrorCode(status);
        return writer.toByteArray();
    }

    private static byte[] encodeProduceResponse(ProduceResponse response) throws MalformedFrameException {
        Writer writer = new Writer();
        writer.writeErrorCode(response.status());
        writer.writeLong(response.baseOffset());
        return writer.toByteArray();
    }

    private static byte[] encodeFetchResponse(FetchResponse response) throws MalformedFrameException {
        Writer writer = new Writer();
        writer.writeErrorCode(response.status());
        writer.writeString(response.topic());
        writer.writeInt(response.partition());
        writer.writeLong(response.nextOffset());
        writer.writeBytes(response.payloadView());
        return writer.toByteArray();
    }

    private static byte[] encodeMetadataResponse(MetadataResponse response) throws MalformedFrameException {
        Writer writer = new Writer();
        writer.writeErrorCode(response.status());
        writer.writeUnsignedShort(response.topics().size());
        for (MetadataResponse.TopicMetadata topic : response.topics()) {
            writer.writeString(topic.topic());
            writer.writeInt(topic.partitionCount());
            writer.writeErrorCode(topic.status());
        }
        return writer.toByteArray();
    }

    private static byte[] encodeCreateTopicResponse(CreateTopicResponse response) throws MalformedFrameException {
        Writer writer = new Writer();
        writer.writeErrorCode(response.status());
        writer.writeString(response.topic());
        writer.writeInt(response.partitionCount());
        return writer.toByteArray();
    }

    private static final class Writer {
        private final java.io.ByteArrayOutputStream output = new java.io.ByteArrayOutputStream();
        private final java.nio.ByteBuffer scratch = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN);

        private void writeShort(short value) throws MalformedFrameException {
            scratch.clear();
            scratch.putShort(value);
            writeScratch(2);
        }

        private void writeInt(int value) throws MalformedFrameException {
            scratch.clear();
            scratch.putInt(value);
            writeScratch(4);
        }

        private void writeLong(long value) throws MalformedFrameException {
            scratch.clear();
            scratch.putLong(value);
            writeScratch(8);
        }

        private void writeScratch(int length) throws MalformedFrameException {
            append(scratch.array(), 0, length);
        }

        private void append(byte[] bytes, int offset, int length) throws MalformedFrameException {
            if (length > ProtocolConstants.MAX_BODY_SIZE - output.size()) {
                throw new MalformedFrameException("Encoded body exceeds maximum frame size");
            }
            output.write(bytes, offset, length);
        }

        private void writeUnsignedShort(int value) throws MalformedFrameException {
            if (value < 0 || value > 65535) throw new MalformedFrameException("String/count length exceeds limit");
            writeShort((short) value);
        }

        private void writeErrorCode(ErrorCode status) throws MalformedFrameException {
            writeShort(status.wireValue());
        }

        private void writeString(String value) throws MalformedFrameException {
            if (value.length() > ProtocolConstants.MAX_STRING_LENGTH) {
                throw new MalformedFrameException("UTF-8 string exceeds maximum length");
            }
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            if (bytes.length > ProtocolConstants.MAX_STRING_LENGTH) {
                throw new MalformedFrameException("UTF-8 string exceeds maximum length");
            }
            ensureCapacity(Short.BYTES + bytes.length);
            writeUnsignedShort(bytes.length);
            append(bytes, 0, bytes.length);
        }

        private void writeBytes(byte[] value) throws MalformedFrameException {
            if (value.length > ProtocolConstants.MAX_BODY_SIZE - Integer.BYTES) {
                throw new MalformedFrameException("Byte array exceeds maximum size");
            }
            ensureCapacity(Integer.BYTES + value.length);
            writeInt(value.length);
            append(value, 0, value.length);
        }

        private void ensureCapacity(int additionalLength) throws MalformedFrameException {
            if (additionalLength > ProtocolConstants.MAX_BODY_SIZE - output.size()) {
                throw new MalformedFrameException("Encoded body exceeds maximum frame size");
            }
        }

        private byte[] toByteArray() {
            return output.toByteArray();
        }
    }

    private static final class Reader {
        private final ByteBuffer buffer;

        private Reader(byte[] bytes) {
            buffer = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        }

        private void require(int length) throws MalformedFrameException {
            if (length < 0 || length > buffer.remaining()) {
                throw new MalformedFrameException("Truncated or invalid body field");
            }
        }

        private short readShort() throws MalformedFrameException {
            require(2);
            return buffer.getShort();
        }

        private int readUnsignedShort() throws MalformedFrameException {
            return readShort() & 0xffff;
        }

        private int readInt() throws MalformedFrameException {
            require(4);
            return buffer.getInt();
        }

        private long readLong() throws MalformedFrameException {
            require(8);
            return buffer.getLong();
        }

        private ErrorCode readErrorCode() throws MalformedFrameException {
            return ErrorCode.fromWireValue(readShort());
        }

        private String readString() throws MalformedFrameException {
            int length = readUnsignedShort();
            if (length > ProtocolConstants.MAX_STRING_LENGTH) {
                throw new MalformedFrameException("UTF-8 string exceeds maximum length");
            }
            require(length);
            byte[] bytes = new byte[length];
            buffer.get(bytes);
            try {
                return java.nio.charset.StandardCharsets.UTF_8.newDecoder()
                        .decode(ByteBuffer.wrap(bytes)).toString();
            } catch (CharacterCodingException exception) {
                throw new MalformedFrameException("Malformed UTF-8 string", exception);
            }
        }

        private byte[] readBytes() throws MalformedFrameException {
            int length = readInt();
            if (length < 0) throw new MalformedFrameException("Negative byte array length");
            if (length > ProtocolConstants.MAX_BODY_SIZE) {
                throw new MalformedFrameException("Byte array exceeds maximum size");
            }
            require(length);
            byte[] bytes = new byte[length];
            buffer.get(bytes);
            return bytes;
        }

        private void requireFinished() throws MalformedFrameException {
            if (buffer.remaining() != 0) {
                throw new MalformedFrameException("Trailing bytes in body");
            }
        }
    }
}
