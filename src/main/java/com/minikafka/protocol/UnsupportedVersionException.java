package com.minikafka.protocol;

public final class UnsupportedVersionException extends ProtocolException {
    private final short version;

    public UnsupportedVersionException(short version) {
        super("Unsupported protocol version: " + version);
        this.version = version;
    }

    public short version() {
        return version;
    }
}
