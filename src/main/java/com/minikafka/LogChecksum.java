package com.minikafka;

public final class LogChecksum {
    private static final int POLYNOMIAL = 0x82F63B78;

    private LogChecksum() {
    }

    public static int crc32c(byte[] bytes) {
        return crc32c(bytes, 0, bytes.length);
    }

    public static int crc32c(byte[] bytes, int offset, int length) {
        if (bytes == null) {
            throw new IllegalArgumentException("bytes must not be null");
        }
        if (offset < 0 || length < 0 || offset > bytes.length - length) {
            throw new IllegalArgumentException("invalid checksum range");
        }

        int crc = 0xFFFFFFFF;
        int end = offset + length;
        for (int i = offset; i < end; i++) {
            crc ^= Byte.toUnsignedInt(bytes[i]);
            for (int bit = 0; bit < 8; bit++) {
                crc = (crc >>> 1) ^ (POLYNOMIAL & -(crc & 1));
            }
        }
        return crc ^ 0xFFFFFFFF;
    }

    public static int crc32c(byte[] first, int firstLength, byte[] second) {
        if (first == null || second == null) {
            throw new IllegalArgumentException("checksum inputs must not be null");
        }
        if (firstLength < 0 || firstLength > first.length) {
            throw new IllegalArgumentException("invalid first checksum range");
        }

        return crc32c(first, firstLength, second, 0, second.length);
    }

    static int crc32c(byte[] first, int firstLength, byte[] second, int offset, int length) {
        int crc = update(0xFFFFFFFF, first, 0, firstLength);
        crc = update(crc, second, offset, length);
        return crc ^ 0xFFFFFFFF;
    }

    private static int update(int crc, byte[] bytes, int offset, int length) {
        int end = offset + length;
        for (int i = offset; i < end; i++) {
            crc ^= Byte.toUnsignedInt(bytes[i]);
            for (int bit = 0; bit < 8; bit++) {
                crc = (crc >>> 1) ^ (POLYNOMIAL & -(crc & 1));
            }
        }
        return crc;
    }
}
