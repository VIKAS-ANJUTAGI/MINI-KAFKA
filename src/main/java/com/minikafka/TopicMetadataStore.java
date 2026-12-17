package com.minikafka;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.UUID;
import java.util.zip.CRC32C;

final class TopicMetadataStore {
    private static final int MAGIC = 0x4D4B544D;
    private static final int VERSION = 1;
    private static final int FIXED_SIZE = Integer.BYTES * 5;
    private static final String FILE_NAME = "metadata.bin";

    private TopicMetadataStore() {
    }

    static Path metadataPath(Path topicDirectory) {
        return topicDirectory.resolve(FILE_NAME);
    }

    static void writeAtomically(Path topicDirectory, TopicMetadata metadata) throws IOException {
        byte[] name = metadata.topicName().getBytes(StandardCharsets.UTF_8);
        ByteBuffer data = ByteBuffer.allocate(FIXED_SIZE + name.length);
        data.putInt(MAGIC);
        data.putInt(VERSION);
        data.putInt(name.length);
        data.put(name);
        data.putInt(metadata.partitionCount());
        CRC32C checksum = new CRC32C();
        checksum.update(data.array(), 0, data.position());
        data.putInt((int) checksum.getValue());
        data.flip();

        Path temporary = topicDirectory.resolve(".metadata-" + UUID.randomUUID() + ".tmp");
        try {
            try (FileChannel channel = FileChannel.open(temporary,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                while (data.hasRemaining()) {
                    channel.write(data);
                }
                channel.force(true);
            }
            Files.move(temporary, metadataPath(topicDirectory), StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    static TopicMetadata read(Path metadataPath) throws IOException {
        long fileSize = Files.size(metadataPath);
        if (fileSize < FIXED_SIZE || fileSize > FIXED_SIZE + 249) {
            throw new IOException("Malformed topic metadata length: " + metadataPath);
        }
        byte[] encoded = Files.readAllBytes(metadataPath);
        if (encoded.length != fileSize) {
            throw new IOException("Malformed topic metadata length: " + metadataPath);
        }
        ByteBuffer data = ByteBuffer.wrap(encoded);
        int magic = data.getInt();
        int version = data.getInt();
        int nameLength = data.getInt();
        if (magic != MAGIC) {
            throw new IOException("Invalid topic metadata magic: " + metadataPath);
        }
        if (version != VERSION) {
            throw new IOException("Unsupported topic metadata version: " + version);
        }
        if (nameLength < 1 || nameLength > 249
                || encoded.length != FIXED_SIZE + nameLength) {
            throw new IOException("Invalid topic metadata name length: " + metadataPath);
        }
        byte[] nameBytes = new byte[nameLength];
        data.get(nameBytes);
        int partitionCount = data.getInt();
        int storedChecksum = data.getInt();
        CRC32C checksum = new CRC32C();
        checksum.update(encoded, 0, encoded.length - Integer.BYTES);
        if ((int) checksum.getValue() != storedChecksum) {
            throw new IOException("Topic metadata checksum mismatch: " + metadataPath);
        }
        String topicName;
        try {
            topicName = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(nameBytes))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new IOException("Invalid topic metadata encoding: " + metadataPath, e);
        }
        try {
            TopicMetadata metadata = new TopicMetadata(topicName, partitionCount);
            if (!Arrays.equals(nameBytes, topicName.getBytes(StandardCharsets.UTF_8))) {
                throw new IOException("Non-canonical topic metadata name: " + metadataPath);
            }
            return metadata;
        } catch (IllegalArgumentException e) {
            throw new IOException("Invalid topic metadata: " + metadataPath, e);
        }
    }
}
