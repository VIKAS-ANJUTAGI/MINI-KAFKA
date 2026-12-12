package com.minikafka;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.*;

class RecordCodecTest {
    @TempDir Path directory;
    private static final byte[] V1 = HexFormat.of().parseHex("4d4b52310000000100000023000000000000000000000003000000005ec7e9f8616263");
    private static final byte[] V2 = HexFormat.of().parseHex("4d4b5231000000020000002b0000000000000000000000000000006500000003000000003179f5ae616263");

    @Test
    void crcVectorAndIndependentGoldenRecords() throws Exception {
        assertEquals(0xe3069283, LogChecksum.crc32c("123456789".getBytes(StandardCharsets.US_ASCII)));
        for (byte[] fixture : new byte[][]{V1, V2}) {
            RecordCodec.Frame frame = decode(fixture);
            assertEquals(0, frame.offset());
            assertEquals(fixture == V1 ? 0 : 101, frame.timestamp());
            assertArrayEquals(new byte[]{97, 98, 99}, frame.payload());
        }
        assertArrayEquals(V2, RecordCodec.encode(0, 101, new byte[]{97, 98, 99}, 43));
    }

    @Test
    void everyTruncationIsIncomplete() {
        for (byte[] fixture : new byte[][]{V1, V2}) {
            for (int size = 0; size < fixture.length; size++) {
                byte[] prefix = Arrays.copyOf(fixture, size);
                assertEquals(RecordCodec.Fault.INCOMPLETE, failure(prefix));
            }
        }
    }

    @Test
    void rejectsMalformedFieldsAndDistinguishesFinalChecksum() {
        for (int field : new int[]{0, 4, 8, 28, 32}) {
            byte[] bad = V2.clone();
            ByteBuffer.wrap(bad).putInt(field, Integer.MAX_VALUE);
            assertEquals(RecordCodec.Fault.CORRUPT, failure(bad));
        }
        byte[] bad = V2.clone();
        bad[40] ^= 1;
        assertEquals(RecordCodec.Fault.CORRUPT_TAIL, failure(bad));
        assertEquals(RecordCodec.Fault.CORRUPT, failure(Arrays.copyOf(bad, bad.length + 1)));
    }

    private RecordCodec.Fault failure(byte[] bytes) {
        return assertThrows(RecordCodec.DecodeException.class, () -> decode(bytes)).fault;
    }

    private RecordCodec.Frame decode(byte[] bytes) throws Exception {
        Path path = directory.resolve("frame");
        Files.write(path, bytes);
        try (var file = new RandomAccessFile(path.toFile(), "r")) {
            return RecordCodec.read(file, path, 0, 128, 0);
        }
    }
}
