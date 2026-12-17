package com.minikafka;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

/** Owns persistent topic metadata and the partition logs opened beneath one storage root. */
public final class TopicManager implements AutoCloseable {
    private static final String TOPICS_DIRECTORY = "topics";
    private static final String STAGING_PREFIX = ".topic-staging-";

    private final Path storageRoot;
    private final Path topicsDirectory;
    private final PartitionOwnership ownership;
    private final AppendIO appendIO;
    private final Map<String, TopicState> topics = new LinkedHashMap<>();
    private final Set<PartitionLog> ownedLogs = new LinkedHashSet<>();
    private final Set<Path> pendingStaging = new LinkedHashSet<>();
    private Lifecycle lifecycle = Lifecycle.OPEN;

    public TopicManager(Path storageRoot) {
        this(storageRoot, new AppendIO());
    }

    TopicManager(Path storageRoot, AppendIO appendIO) {
        if (storageRoot == null) {
            throw new IllegalArgumentException("storageRoot must not be null");
        }
        if (appendIO == null) {
            throw new IllegalArgumentException("appendIO must not be null");
        }
        PartitionOwnership acquired = null;
        Path resolvedRoot;
        try {
            Files.createDirectories(storageRoot.toAbsolutePath());
            resolvedRoot = storageRoot.toRealPath();
            if (!Files.isDirectory(resolvedRoot, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("Storage root is not a directory: " + resolvedRoot);
            }
            Path lockPath = resolvedRoot.resolve(".topic-manager.lock");
            if (Files.isSymbolicLink(lockPath)) {
                throw new IOException("Topic manager lock must not be a symbolic link: " + lockPath);
            }
            acquired = PartitionOwnership.acquire(lockPath);
        } catch (IOException e) {
            throw new LogIOException("Unable to own topic storage root: " + storageRoot, e);
        }
        this.storageRoot = resolvedRoot;
        this.topicsDirectory = resolvedRoot.resolve(TOPICS_DIRECTORY);
        this.ownership = acquired;
        this.appendIO = appendIO;
        try {
            initialize();
        } catch (IOException e) {
            cleanupAfterInitializationFailure(e);
            throw new LogIOException("Unable to recover topics from " + storageRoot, e);
        } catch (RuntimeException | Error e) {
            cleanupAfterInitializationFailure(e);
            throw e;
        }
    }

    public synchronized TopicMetadata createTopic(String topicName, int partitionCount) {
        ensureOpen();
        TopicMetadata metadata = new TopicMetadata(topicName, partitionCount);
        String caseAlias = topics.keySet().stream()
                .filter(existing -> existing.equalsIgnoreCase(topicName))
                .findFirst().orElse(null);
        if (caseAlias != null) {
            throw new IllegalStateException(
                    "Topic name conflicts with existing topic: " + caseAlias);
        }
        if (Files.exists(topicDirectory(topicName), LinkOption.NOFOLLOW_LINKS)) {
            if (!topics.containsKey(topicName)) {
                loadAndCacheTopic(topicName);
            }
            throw new IllegalStateException("Topic already exists: " + topicName);
        }

        Path staging = storageRoot.resolve(STAGING_PREFIX + UUID.randomUUID());
        List<PartitionLog> stagedLogs = new ArrayList<>();
        boolean stagingCreated = false;
        boolean published = false;
        try {
            Files.createDirectory(staging);
            stagingCreated = true;
            pendingStaging.add(staging);
            Path partitions = Files.createDirectory(staging.resolve("partitions"));
            for (int partitionId = 0; partitionId < partitionCount; partitionId++) {
                Path partitionDirectory = Files.createDirectory(
                        partitions.resolve(partitionDirectoryName(partitionId)));
                PartitionLog log = newPartitionLog(partitionDirectory.resolve("partition.log"));
                stagedLogs.add(log);
                ownedLogs.add(log);
            }
            TopicMetadataStore.writeAtomically(staging, metadata);
            closeStagedLogs(stagedLogs);
            Path destination = topicDirectory(topicName);
            if (Files.exists(destination, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("Topic directory already exists: " + destination);
            }
            Files.move(staging, destination, StandardCopyOption.ATOMIC_MOVE);
            published = true;
            pendingStaging.remove(staging);
            TopicState state = openTopic(destination, metadata);
            topics.put(topicName, state);
            return metadata;
        } catch (IOException e) {
            if (!published && stagingCreated) {
                cleanupUnpublishedCreation(staging, stagedLogs, e);
            }
            throw new LogIOException(
                    (published ? "Topic was published but could not be opened: "
                            : "Unable to create topic: ") + topicName, e);
        } catch (RuntimeException | Error e) {
            if (!published && stagingCreated) {
                cleanupUnpublishedCreation(staging, stagedLogs, e);
            }
            throw e;
        }
    }

    public synchronized List<String> listTopics() {
        ensureOpen();
        return List.copyOf(new TreeSet<>(topics.keySet()));
    }

    public synchronized TopicMetadata getTopicMetadata(String topicName) {
        ensureOpen();
        TopicNames.validate(topicName);
        TopicState state = topics.get(topicName);
        if (state == null && Files.exists(topicDirectory(topicName), LinkOption.NOFOLLOW_LINKS)) {
            state = loadAndCacheTopic(topicName);
        }
        if (state == null) {
            throw new IllegalArgumentException("Unknown topic: " + topicName);
        }
        return state.metadata();
    }

    public synchronized PartitionLog getPartition(TopicPartition topicPartition) {
        ensureOpen();
        if (topicPartition == null) {
            throw new IllegalArgumentException("topicPartition must not be null");
        }
        TopicState state = topics.get(topicPartition.topicName());
        if (state == null && Files.exists(
                topicDirectory(topicPartition.topicName()), LinkOption.NOFOLLOW_LINKS)) {
            state = loadAndCacheTopic(topicPartition.topicName());
        }
        if (state == null) {
            throw new IllegalArgumentException("Unknown topic: " + topicPartition.topicName());
        }
        if (topicPartition.partitionId() >= state.metadata().partitionCount()) {
            throw new IllegalArgumentException("Unknown partition: " + topicPartition);
        }
        PartitionLog partition = state.partitions().get(topicPartition.partitionId());
        if (!partition.isOpen()) {
            lifecycle = Lifecycle.CLOSING;
            throw new IllegalStateException(
                    "Partition log was closed outside the topic manager: " + topicPartition);
        }
        return partition;
    }

    public synchronized PartitionLog getPartition(String topicName, int partitionId) {
        return getPartition(new TopicPartition(topicName, partitionId));
    }

    @Override
    public synchronized void close() {
        if (lifecycle == Lifecycle.CLOSED) {
            return;
        }
        lifecycle = Lifecycle.CLOSING;
        List<Throwable> failures = new ArrayList<>();
        closeOwnedLogs(failures);
        deletePendingStaging(failures);
        if (failures.isEmpty()) {
            try {
                ownership.close();
            } catch (IOException | RuntimeException e) {
                failures.add(e);
            }
        }
        if (failures.isEmpty()) {
            lifecycle = Lifecycle.CLOSED;
            topics.clear();
            return;
        }
        LogIOException failure = new LogIOException(
                "Unable to close topic manager for " + storageRoot, failures.getFirst());
        for (int i = 1; i < failures.size(); i++) {
            failure.addSuppressed(failures.get(i));
        }
        throw failure;
    }

    private void initialize() throws IOException {
        cleanInterruptedCreations();
        if (Files.notExists(topicsDirectory, LinkOption.NOFOLLOW_LINKS)) {
            Files.createDirectory(topicsDirectory);
        }
        requireDirectory(topicsDirectory, "topics directory");
        List<Path> topicDirectories = new ArrayList<>();
        Set<String> normalizedNames = new LinkedHashSet<>();
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(topicsDirectory)) {
            for (Path entry : entries) {
                if (!Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS)) {
                    throw new IOException("Unexpected entry in topics directory: " + entry);
                }
                String name = entry.getFileName().toString();
                TopicNames.validate(name);
                if (!normalizedNames.add(name.toLowerCase(java.util.Locale.ROOT))) {
                    throw new IOException("Topic names alias on case-insensitive filesystems: "
                            + name);
                }
                topicDirectories.add(entry);
            }
        } catch (IOException e) {
            throw e;
        } catch (IllegalArgumentException e) {
            throw new IOException("Unsafe topic directory name", e);
        }
        topicDirectories.sort(Comparator.comparing(path -> path.getFileName().toString()));
        for (Path topicDirectory : topicDirectories) {
            TopicMetadata metadata = validateTopicDirectory(topicDirectory);
            TopicState state = openTopic(topicDirectory, metadata);
            if (topics.putIfAbsent(metadata.topicName(), state) != null) {
                throw new IOException("Duplicate topic metadata: " + metadata.topicName());
            }
        }
    }

    private TopicState loadAndCacheTopic(String topicName) {
        Path directory = topicDirectory(topicName);
        try {
            TopicMetadata metadata = validateTopicDirectory(directory);
            TopicState state = openTopic(directory, metadata);
            if (!metadata.topicName().equals(topicName)) {
                throw new IOException("Topic directory and metadata names differ: " + directory);
            }
            topics.put(topicName, state);
            return state;
        } catch (IOException e) {
            throw new LogIOException("Unable to load topic: " + topicName, e);
        }
    }

    private TopicMetadata validateTopicDirectory(Path topicDirectory) throws IOException {
        requireDirectory(topicDirectory, "topic directory");
        Path metadataPath = TopicMetadataStore.metadataPath(topicDirectory);
        Path partitionsPath = topicDirectory.resolve("partitions");
        requireExactEntries(topicDirectory, Set.of("metadata.bin", "partitions"));
        if (!Files.isRegularFile(metadataPath, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Missing or invalid topic metadata: " + metadataPath);
        }
        requireDirectory(partitionsPath, "partitions directory");
        TopicMetadata metadata = TopicMetadataStore.read(metadataPath);
        if (!metadata.topicName().equals(topicDirectory.getFileName().toString())) {
            throw new IOException("Topic metadata name does not match directory: " + topicDirectory);
        }
        Set<String> expected = new LinkedHashSet<>();
        for (int i = 0; i < metadata.partitionCount(); i++) {
            expected.add(partitionDirectoryName(i));
        }
        requireExactEntries(partitionsPath, expected);
        for (String name : expected) {
            requireDirectory(partitionsPath.resolve(name), "partition directory");
        }
        return metadata;
    }

    private TopicState openTopic(Path topicDirectory, TopicMetadata metadata) throws IOException {
        List<PartitionLog> partitions = new ArrayList<>(metadata.partitionCount());
        Path partitionRoot = topicDirectory.resolve("partitions");
        try {
            for (int i = 0; i < metadata.partitionCount(); i++) {
                Path logPath = partitionRoot.resolve(partitionDirectoryName(i))
                        .resolve("partition.log");
                validatePartitionStorage(logPath.getParent());
                PartitionLog log = newPartitionLog(logPath);
                ownedLogs.add(log);
                partitions.add(log);
            }
            return new TopicState(metadata, List.copyOf(partitions));
        } catch (RuntimeException | Error failure) {
            closeLogsAfterFailure(partitions, failure);
            throw failure;
        }
    }

    private void closeStagedLogs(List<PartitionLog> stagedLogs) throws IOException {
        IOException failure = null;
        for (PartitionLog log : stagedLogs) {
            try {
                log.close();
                ownedLogs.remove(log);
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = new IOException("Unable to close staged partition log", e);
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private PartitionLog newPartitionLog(Path logPath) {
        return new PartitionLog(logPath, PartitionLog.DEFAULT_INDEX_INTERVAL,
                PartitionLog.DEFAULT_MAX_RECORD_SIZE, PartitionLog.DEFAULT_SEGMENT_SIZE,
                PartitionLog.DEFAULT_SEGMENT_RECORD_LIMIT,
                PartitionLog.DEFAULT_TIMESTAMP_INDEX_INTERVAL, appendIO);
    }

    private void cleanupUnpublishedCreation(
            Path staging, List<PartitionLog> stagedLogs, Throwable failure) {
        boolean resourcesClosed = true;
        for (PartitionLog log : stagedLogs) {
            try {
                log.close();
                ownedLogs.remove(log);
            } catch (RuntimeException closeFailure) {
                resourcesClosed = false;
                failure.addSuppressed(closeFailure);
            }
        }
        if (resourcesClosed) {
            try {
                deleteTree(staging);
                pendingStaging.remove(staging);
            } catch (IOException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
        }
    }

    private void closeOwnedLogs(List<Throwable> failures) {
        for (PartitionLog log : List.copyOf(ownedLogs)) {
            try {
                log.close();
                ownedLogs.remove(log);
            } catch (RuntimeException e) {
                failures.add(e);
            }
        }
    }

    private void deletePendingStaging(List<Throwable> failures) {
        for (Path staging : List.copyOf(pendingStaging)) {
            try {
                deleteTree(staging);
                pendingStaging.remove(staging);
            } catch (IOException e) {
                failures.add(e);
            }
        }
    }

    private void cleanInterruptedCreations() throws IOException {
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(storageRoot,
                STAGING_PREFIX + "*")) {
            for (Path entry : entries) {
                if (!Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS)) {
                    throw new IOException("Invalid interrupted topic creation entry: " + entry);
                }
                deleteTree(entry);
            }
        }
    }

    private void cleanupAfterInitializationFailure(Throwable failure) {
        List<Throwable> cleanupFailures = new ArrayList<>();
        closeOwnedLogs(cleanupFailures);
        for (Path staging : List.copyOf(pendingStaging)) {
            try {
                deleteTree(staging);
            } catch (IOException e) {
                cleanupFailures.add(e);
            }
        }
        try {
            ownership.close();
        } catch (IOException | RuntimeException e) {
            cleanupFailures.add(e);
        }
        cleanupFailures.forEach(failure::addSuppressed);
    }

    private void closeLogsAfterFailure(Collection<PartitionLog> logs, Throwable failure) {
        for (PartitionLog log : logs) {
            try {
                log.close();
                ownedLogs.remove(log);
            } catch (RuntimeException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
        }
    }

    private static void requireDirectory(Path path, String description) throws IOException {
        if (!Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Missing or invalid " + description + ": " + path);
        }
    }

    private static void validatePartitionStorage(Path directory) throws IOException {
        requireDirectory(directory, "partition directory");
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(directory)) {
            for (Path entry : entries) {
                if (!Files.isRegularFile(entry, LinkOption.NOFOLLOW_LINKS)) {
                    throw new IOException("Unexpected or unsafe partition storage entry: " + entry);
                }
            }
        }
    }

    private static void requireExactEntries(Path directory, Set<String> expected)
            throws IOException {
        Set<String> actual = new TreeSet<>();
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(directory)) {
            for (Path entry : entries) {
                actual.add(entry.getFileName().toString());
            }
        }
        if (!actual.equals(new TreeSet<>(expected))) {
            throw new IOException("Unexpected directory contents in " + directory
                    + ": expected " + expected + " but found " + actual);
        }
    }

    private static void deleteTree(Path path) throws IOException {
        if (Files.notExists(path, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        Files.walkFileTree(path, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attributes)
                    throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path directory, IOException failure)
                    throws IOException {
                if (failure != null) {
                    throw failure;
                }
                Files.delete(directory);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    private static String partitionDirectoryName(int partitionId) {
        return String.format(java.util.Locale.ROOT, "partition-%05d", partitionId);
    }

    private Path topicDirectory(String topicName) {
        return topicsDirectory.resolve(topicName);
    }

    private void ensureOpen() {
        if (lifecycle != Lifecycle.OPEN) {
            throw new IllegalStateException("Topic manager is not open");
        }
    }

    private enum Lifecycle {
        OPEN, CLOSING, CLOSED
    }

    private record TopicState(TopicMetadata metadata, List<PartitionLog> partitions) {
    }
}
