package com.minikafka.protocol;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class BinaryProtocolTest {
    @Test
    void pingRequestWireFixture() throws Exception {
        byte[] bytes = FrameEncoder.encodeRequest(new ProtocolRequest(42, new PingRequest()));
        assertArrayEquals(new byte[]{
                0, 0, 0, 12,
                0, 1,
                0, 0,
                0, 0, 0, 42,
                0, 0, 0, 0
        }, bytes);
    }

    @Test
    void produceRequestWireFixture() throws Exception {
        byte[] bytes = FrameEncoder.encodeRequest(new ProtocolRequest(9,
                new ProduceRequest("t", 2, 3L, new byte[]{(byte) 0xAA})));
        assertArrayEquals(new byte[]{
                0, 0, 0, 32,
                0, 1, 0, 1,
                0, 0, 0, 9,
                0, 0, 0, 0,
                0, 1, 't',
                0, 0, 0, 2,
                0, 0, 0, 0, 0, 0, 0, 3,
                0, 0, 0, 1, (byte) 0xAA
        }, bytes);
    }

    @Test
    void pingRoundTrip() throws Exception {
        ProtocolRequest request = new ProtocolRequest(7, new PingRequest());
        byte[] encoded = FrameEncoder.encodeRequest(request);
        FrameDecoder decoder = new FrameDecoder();
        Frame frame = decoder.decode(encoded).getFirst();
        ProtocolRequest decoded = ProtocolCodec.decodeRequest(frame);
        assertEquals(ApiKey.PING, decoded.apiKey());
        assertEquals(7, decoded.correlationId());

        ProtocolResponse response = new ProtocolResponse(7, new PingResponse(ErrorCode.NONE));
        Frame responseFrame = decoder.decode(FrameEncoder.encodeResponse(response)).getFirst();
        ProtocolResponse decodedResponse = ProtocolCodec.decodeResponse(responseFrame);
        assertEquals(ErrorCode.NONE, decodedResponse.status());
    }

    @Test
    void fragmentedAndCombinedFrames() throws Exception {
        byte[] ping = FrameEncoder.encodeRequest(new ProtocolRequest(1, new PingRequest()));
        byte[] produce = FrameEncoder.encodeRequest(new ProtocolRequest(2,
                new ProduceRequest("orders", 3, 123L, new byte[]{1, 2, 3})));
        byte[] combined = ByteBuffer.allocate(ping.length + produce.length)
                .put(ping).put(produce).array();
        FrameDecoder decoder = new FrameDecoder();
        assertTrue(decoder.decode(combined, 0, 5).isEmpty());
        List<Frame> frames = decoder.decode(combined, 5, combined.length - 5);
        assertEquals(2, frames.size());
        assertEquals(1, frames.get(0).correlationId());
        assertEquals(2, frames.get(1).correlationId());
    }

    @Test
    void largeFragmentedFrameDecodesWithoutRetainingItsBuffer() throws Exception {
        ProtocolRequest request = new ProtocolRequest(8,
                new ProduceRequest("large", 1, 2L, new byte[100_000]));
        byte[] encoded = FrameEncoder.encodeRequest(request);
        FrameDecoder decoder = new FrameDecoder();
        List<Frame> decoded = new java.util.ArrayList<>();
        for (int offset = 0; offset < encoded.length; offset += 997) {
            int length = Math.min(997, encoded.length - offset);
            decoded.addAll(decoder.decode(encoded, offset, length));
        }
        assertEquals(1, decoded.size());
        assertEquals(0, decoder.bufferedBytes());
        ProtocolRequest result = ProtocolCodec.decodeRequest(decoded.getFirst());
        assertEquals(100_000, ((ProduceRequest) result.body()).payload().length);
    }

    @Test
    void rejectsUnsupportedVersionAndFlags() throws Exception {
        byte[] versionBytes = FrameEncoder.encodeRequest(new ProtocolRequest(1, new PingRequest()));
        ByteBuffer.wrap(versionBytes).putShort(4, (short) 2);
        FrameDecoder decoder = new FrameDecoder();
        assertThrows(UnsupportedVersionException.class, () -> decoder.decode(versionBytes));

        byte[] flagBytes = FrameEncoder.encodeRequest(new ProtocolRequest(1, new PingRequest()));
        ByteBuffer.wrap(flagBytes).putInt(12, 2);
        assertThrows(MalformedFrameException.class, () -> new FrameDecoder().decode(flagBytes));
    }

    @Test
    void rejectsTrailingAndOversizedLength() throws Exception {
        FrameDecoder decoder = new FrameDecoder();
        decoder.decode(new byte[]{0, 0, 0, 12});
        assertThrows(MalformedFrameException.class, decoder::finish);

        byte[] oversized = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN)
                .putInt(ProtocolConstants.MAX_COMPLETE_FRAME_SIZE).array();
        assertThrows(MalformedFrameException.class, () -> new FrameDecoder().decode(oversized));
    }

    @Test
    void defensiveCopiesAndTrailingBodyBytes() throws Exception {
        byte[] payload = {9, 8};
        ProduceRequest request = new ProduceRequest("t", 0, 1L, payload);
        payload[0] = 0;
        assertEquals(9, request.payload()[0]);
        byte[] exposedPayload = request.payload();
        exposedPayload[0] = 0;
        assertEquals(9, request.payload()[0]);

        byte[] frameBody = {3};
        Frame immutableFrame = new Frame(ProtocolConstants.VERSION, ApiKey.PING, 1, 0, frameBody);
        frameBody[0] = 0;
        assertEquals(3, immutableFrame.body()[0]);
        byte[] exposedFrameBody = immutableFrame.body();
        exposedFrameBody[0] = 0;
        assertEquals(3, immutableFrame.body()[0]);

        byte[] responsePayload = {5, 6};
        FetchResponse response = new FetchResponse(ErrorCode.NONE, "t", 0, 1, responsePayload);
        responsePayload[0] = 0;
        byte[] exposedResponsePayload = response.payload();
        exposedResponsePayload[0] = 0;
        assertEquals(5, response.payload()[0]);

        byte[] encoded = FrameEncoder.encodeRequest(new ProtocolRequest(1, request));
        Frame frame = new FrameDecoder().decode(encoded).getFirst();
        ProtocolCodec.decodeRequest(frame);

        Frame trailingFrame = new Frame(ProtocolConstants.VERSION, ApiKey.PING, 1, 0,
                new byte[]{0});
        assertThrows(MalformedFrameException.class, () -> ProtocolCodec.decodeRequest(trailingFrame));
    }

    @Test
    void malformedUtf8AndInvalidFieldsAreProtocolErrors() throws Exception {
        ByteBuffer malformedUtf8 = ByteBuffer.allocate(2 + 1 + 4 + 8 + 4)
                .order(ByteOrder.BIG_ENDIAN);
        malformedUtf8.putShort((short) 1).put((byte) 0xC3)
                .putInt(0).putLong(0L).putInt(0);
        Frame invalidStringFrame = new Frame(ProtocolConstants.VERSION, ApiKey.PRODUCE,
                1, 0, malformedUtf8.array());
        assertThrows(MalformedFrameException.class,
                () -> ProtocolCodec.decodeRequest(invalidStringFrame));

        ByteBuffer negativePartition = ByteBuffer.allocate(2 + 4 + 8 + 4)
                .order(ByteOrder.BIG_ENDIAN);
        negativePartition.putShort((short) 0).putInt(-1).putLong(0L).putInt(0);
        Frame invalidPartitionFrame = new Frame(ProtocolConstants.VERSION, ApiKey.PRODUCE,
                1, 0, negativePartition.array());
        assertThrows(MalformedFrameException.class,
                () -> ProtocolCodec.decodeRequest(invalidPartitionFrame));

        Frame invalidStatusFrame = new Frame(ProtocolConstants.VERSION, ApiKey.PING,
                1, ProtocolConstants.FLAG_RESPONSE, new byte[]{0, 99});
        assertThrows(MalformedFrameException.class,
                () -> ProtocolCodec.decodeResponse(invalidStatusFrame));

        ByteBuffer negativeOffset = ByteBuffer.allocate(Short.BYTES + Long.BYTES)
                .order(ByteOrder.BIG_ENDIAN).putShort((short) 0).putLong(-1L);
        Frame invalidResponseFrame = new Frame(ProtocolConstants.VERSION, ApiKey.PRODUCE,
                1, ProtocolConstants.FLAG_RESPONSE, negativeOffset.array());
        assertThrows(MalformedFrameException.class,
                () -> ProtocolCodec.decodeResponse(invalidResponseFrame));
    }

    @Test
    void encodedBodyLimitIsCheckedBeforeWritingPayload() {
        byte[] payload = new byte[ProtocolConstants.MAX_BODY_SIZE - Integer.BYTES];
        ProduceRequest request = new ProduceRequest("", 0, 0L, payload);
        assertThrows(MalformedFrameException.class,
                () -> FrameEncoder.encodeRequest(new ProtocolRequest(1, request)));
    }

    @Test
    void everyApiBodyRoundTrips() throws Exception {
        List<RequestBody> requests = List.of(
                new PingRequest(),
                new ProduceRequest("orders", 2, 1234L, new byte[]{1, 2}),
                new FetchRequest("orders", 2, 10L, 4096),
                new MetadataRequest(List.of("orders", "users")),
                new CreateTopicRequest("events", 3, 1));
        List<ResponseBody> responses = List.of(
                new PingResponse(ErrorCode.NONE),
                new ProduceResponse(ErrorCode.NONE, 10L),
                new FetchResponse(ErrorCode.NONE, "orders", 2, 12L, new byte[]{3, 4}),
                new MetadataResponse(ErrorCode.NONE, List.of(
                        new MetadataResponse.TopicMetadata("orders", 2, ErrorCode.NONE))),
                new CreateTopicResponse(ErrorCode.NONE, "events", 3));

        for (int i = 0; i < requests.size(); i++) {
            ProtocolRequest request = new ProtocolRequest(i, requests.get(i));
            Frame requestFrame = new FrameDecoder().decode(FrameEncoder.encodeRequest(request)).getFirst();
            ProtocolRequest decodedRequest = ProtocolCodec.decodeRequest(requestFrame);
            assertEquals(request.apiKey(), decodedRequest.apiKey());
            assertEquals(request.correlationId(), decodedRequest.correlationId());

            ProtocolResponse response = new ProtocolResponse(i, responses.get(i));
            Frame responseFrame = new FrameDecoder().decode(FrameEncoder.encodeResponse(response)).getFirst();
            ProtocolResponse decodedResponse = ProtocolCodec.decodeResponse(responseFrame);
            assertEquals(response.apiKey(), decodedResponse.apiKey());
            assertEquals(response.correlationId(), decodedResponse.correlationId());
            assertEquals(ErrorCode.NONE, decodedResponse.status());
        }
    }

}
