package com.minikafka.protocol;

public final class ProtocolConstants {
    public static final short VERSION = 1;
    public static final int FLAG_RESPONSE = 1;
    public static final int HEADER_SIZE = 16;
    public static final int LENGTH_FIELD_SIZE = 4;
    public static final int FOLLOWING_HEADER_SIZE = 12;
    public static final int MAX_COMPLETE_FRAME_SIZE = 16 * 1024 * 1024;
    public static final int MAX_BODY_SIZE = MAX_COMPLETE_FRAME_SIZE - HEADER_SIZE;
    public static final int MAX_STRING_LENGTH = 65_535;
    public static final int MAX_TOPIC_COUNT = 1024;

    private ProtocolConstants() {
    }
}
