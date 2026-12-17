package com.minikafka.protocol;

public enum ApiKey {
    PING(0),
    PRODUCE(1),
    FETCH(2),
    METADATA(3),
    CREATE_TOPIC(4);

    private final short wireValue;

    ApiKey(int wireValue) {
        this.wireValue = (short) wireValue;
    }

    public short wireValue() {
        return wireValue;
    }

    public static ApiKey fromWireValue(short value) throws UnsupportedApiKeyException {
        for (ApiKey apiKey : values()) {
            if (apiKey.wireValue == value) {
                return apiKey;
            }
        }
        throw new UnsupportedApiKeyException(value);
    }
}
