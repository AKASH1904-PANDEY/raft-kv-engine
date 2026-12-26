package com.raftlite.wal;

import com.raftlite.core.PersistentMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32;

/**
 * Durable store for Raft {@link PersistentMetadata} ({@code currentTerm} and {@code votedFor}).
 *
 * <p>Updates are crash-safe using write-to-temp + {@code fsync} ({@link FileChannel#force(boolean)})
 * + atomic rename into place. Each file is protected by a magic header, version tag, and CRC32.
 *
 * <p>Binary format:
 * <pre>
 *   [int32 magic = 0x524D4554 ("RMET")]
 *   [int32 version = 1]
 *   [int64 currentTerm]
 *   [int32 votedForLen] (-1 for null, otherwise UTF-8 byte length)
 *   [byte[votedForLen] votedForUtf8]
 *   [int32 crc32] (computed over all preceding bytes)
 * </pre>
 */
public final class MetadataStore {

    private static final Logger log = LoggerFactory.getLogger(MetadataStore.class);
    private static final int MAGIC = 0x524D4554; // "RMET"
    private static final int VERSION = 1;
    private static final int FIXED_HEADER_BYTES = Integer.BYTES + Integer.BYTES + Long.BYTES + Integer.BYTES;
    private static final int MAX_VOTED_FOR_BYTES = 1024;

    private final Path filePath;
    private final Path tempFilePath;
    private final ReentrantLock lock = new ReentrantLock();
    private PersistentMetadata cached;

    public MetadataStore(Path filePath) throws IOException {
        this.filePath = Objects.requireNonNull(filePath, "filePath must not be null");
        Path parent = filePath.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        this.tempFilePath = filePath.resolveSibling(filePath.getFileName() + ".tmp");
        this.cached = readFromDisk();
    }

    /**
     * Returns the latest durably persisted metadata.
     */
    public PersistentMetadata load() {
        lock.lock();
        try {
            return cached;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Atomically persists {@code metadata} with fsync before returning.
     *
     * <p>Double-enforces Raft safety invariants at the persistence boundary:
     * {@code currentTerm} cannot decrease, and {@code votedFor} cannot change within the same term.
     */
    public void save(PersistentMetadata metadata) throws IOException {
        Objects.requireNonNull(metadata, "metadata must not be null");
        lock.lock();
        try {
            validateTransition(cached, metadata);
            byte[] encoded = encode(metadata);

            try (FileChannel channel = FileChannel.open(
                    tempFilePath,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE)) {
                writeFully(channel, ByteBuffer.wrap(encoded));
                channel.force(true);
            }

            moveAtomically(tempFilePath, filePath);
            cached = metadata;
            log.debug("Persisted metadata term={} votedFor={}", metadata.currentTerm(), metadata.votedFor());
        } finally {
            lock.unlock();
        }
    }

    public Path filePath() {
        return filePath;
    }

    private PersistentMetadata readFromDisk() throws IOException {
        if (!Files.exists(filePath)) {
            return PersistentMetadata.initial();
        }
        byte[] bytes = Files.readAllBytes(filePath);
        return decode(bytes);
    }

    private static void validateTransition(PersistentMetadata current, PersistentMetadata next) {
        if (next.currentTerm() < current.currentTerm()) {
            throw new IllegalStateException(
                    "Refusing to persist decreasing term: current=" + current.currentTerm()
                            + ", next=" + next.currentTerm());
        }
        if (next.currentTerm() == current.currentTerm()
                && current.votedFor() != null
                && !Objects.equals(current.votedFor(), next.votedFor())) {
            throw new IllegalStateException(
                    "Refusing to overwrite vote in term " + current.currentTerm()
                            + ": current=" + current.votedFor() + ", next=" + next.votedFor());
        }
    }

    private static byte[] encode(PersistentMetadata metadata) {
        byte[] votedForBytes = (metadata.votedFor() == null)
                ? null
                : metadata.votedFor().getBytes(StandardCharsets.UTF_8);
        int votedForLen = (votedForBytes == null) ? -1 : votedForBytes.length;
        int payloadLen = FIXED_HEADER_BYTES + (votedForBytes == null ? 0 : votedForBytes.length);

        ByteBuffer buffer = ByteBuffer.allocate(payloadLen + Integer.BYTES);
        buffer.putInt(MAGIC);
        buffer.putInt(VERSION);
        buffer.putLong(metadata.currentTerm());
        buffer.putInt(votedForLen);
        if (votedForBytes != null) {
            buffer.put(votedForBytes);
        }

        int crc = computeCrc(buffer.array(), 0, payloadLen);
        buffer.putInt(crc);
        return buffer.array();
    }

    private static PersistentMetadata decode(byte[] bytes) throws IOException {
        if (bytes.length < FIXED_HEADER_BYTES + Integer.BYTES) {
            throw new WalCorruptionException("Metadata file truncated: size=" + bytes.length);
        }

        int payloadLen = bytes.length - Integer.BYTES;
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        int magic = buffer.getInt();
        if (magic != MAGIC) {
            throw new WalCorruptionException("Invalid metadata magic: 0x" + Integer.toHexString(magic));
        }
        int version = buffer.getInt();
        if (version != VERSION) {
            throw new WalCorruptionException("Unsupported metadata version: " + version);
        }
        long term = buffer.getLong();
        int votedForLen = buffer.getInt();

        if (votedForLen < -1 || votedForLen > MAX_VOTED_FOR_BYTES) {
            throw new WalCorruptionException("Invalid votedFor length: " + votedForLen);
        }
        int expectedLen = FIXED_HEADER_BYTES + Math.max(0, votedForLen) + Integer.BYTES;
        if (bytes.length != expectedLen) {
            throw new WalCorruptionException(
                    "Metadata file size mismatch: expected=" + expectedLen + ", actual=" + bytes.length);
        }

        String votedFor = null;
        if (votedForLen >= 0) {
            byte[] votedForBytes = new byte[votedForLen];
            buffer.get(votedForBytes);
            votedFor = new String(votedForBytes, StandardCharsets.UTF_8);
        }

        int storedCrc = buffer.getInt();
        int computedCrc = computeCrc(bytes, 0, payloadLen);
        if (storedCrc != computedCrc) {
            throw new WalCorruptionException(
                    "Metadata CRC mismatch: stored=" + storedCrc + ", computed=" + computedCrc);
        }

        try {
            return new PersistentMetadata(term, votedFor);
        } catch (IllegalArgumentException e) {
            throw new WalCorruptionException("Invalid persisted metadata values", e);
        }
    }

    private static int computeCrc(byte[] data, int offset, int length) {
        CRC32 crc32 = new CRC32();
        crc32.update(data, offset, length);
        return (int) crc32.getValue();
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }

    private static void moveAtomically(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            log.warn("Atomic move not supported for {}; falling back to standard replace", target);
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
