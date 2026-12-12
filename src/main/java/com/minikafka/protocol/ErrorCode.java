package com.minikafka.protocol;

public enum ErrorCode {
    NONE(0),
    UNSUPPORTED_VERSION(1),
    UNSUPPORTED_OPERATION(2),
    MALFORMED_REQUEST(3),
    INVALID_ARGUMENT(4),
    UNKNOWN_TOPIC(5),
    INTERNAL_ERROR(6);

    private final short wireValue;

    ErrorCode(int wireValue) {
        this.wireValue = (short) wireValue;
    }

    public short wireValue() {
        return wireValue;
    }

    public static ErrorCode fromWireValue(short value) throws MalformedFrameException {
        for (ErrorCode code : values()) {
            if (code.wireValue == value) {
                return code;
            }
        }
        throw new MalformedFrameException("Unsupported error code: " + value);
    }
}
