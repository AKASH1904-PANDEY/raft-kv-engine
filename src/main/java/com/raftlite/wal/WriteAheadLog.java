package com.raftlite.wal;

import com.google.protobuf.InvalidProtocolBufferException;
import com.raftlite.core.LogEntry;
import com.raftlite.proto.LogEntryProto;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32;

/**
 * Append-only, disk-backed Write-Ahead Log (WAL) using pure Java {@link FileChannel} with {@code fsync}.
 *
 * <p>On-disk file format (version 2 with self-describing compaction header):
 * <pre>
 *   File header (24 bytes):
 *     [int32 magic = 0x5257414C ("RWAL")]
 *     [int32 version = 2]
 *     [int64 baseIndex]   // last index covered by snapshot (0 when uncompacted)
 *     [int64 baseTerm]    // term of baseIndex (0 when uncompacted)
 *
 *   Repeated entry frames (for contiguous indices baseIndex+1 .. lastIndex):
 *     [int32 payloadLength]   // serialized LogEntryProto byte length
 *     [int32 crc32]           // CRC32 over payloadLength bytes + payload bytes
 *     [byte[payloadLength]]   // LogEntryProto bytes
 * </pre>
 */
public final class WriteAheadLog implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(WriteAheadLog.class);

    static final int FILE_MAGIC = 0x5257414C; // "RWAL"
    static final int FILE_VERSION = 2;
    static final int FILE_HEADER_BYTES = Integer.BYTES + Integer.BYTES + Long.BYTES + Long.BYTES;
    static final int HEADER_BYTES = Integer.BYTES + Integer.BYTES; // length + crc32
    static final int MAX_ENTRY_BYTES = 16 * 1024 * 1024; // 16 MiB sanity guard

    private final Path filePath;
    private final Path tempFilePath;
    private final ReentrantLock lock = new ReentrantLock();

    private FileChannel channel;
    private long baseIndex = 0L;
    private long baseTerm = 0L;
    private final List<LogEntry> entries = new ArrayList<>();
    private final List<Long> offsets = new ArrayList<>();
    private long validEndOffset = FILE_HEADER_BYTES;
    private boolean closed = false;

    private WriteAheadLog(Path filePath, FileChannel channel) throws IOException {
        this.filePath = filePath;
        this.tempFilePath = filePath.resolveSibling(filePath.getFileName() + ".compact.tmp");
        this.channel = channel;
        recover();
    }

    /**
     * Opens (or creates) a WAL file and replays/recovers all intact entries.
     */
    public static WriteAheadLog open(Path walFile) throws IOException {
        Objects.requireNonNull(walFile, "walFile must not be null");
        Path parent = walFile.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        FileChannel channel = openChannel(walFile);
        try {
            return new WriteAheadLog(walFile, channel);
        } catch (IOException | RuntimeException e) {
            try {
                channel.close();
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    /**
     * Appends a single contiguous entry and fsyncs to disk.
     */
    public void append(LogEntry entry) throws IOException {
        Objects.requireNonNull(entry, "entry must not be null");
        appendAll(List.of(entry));
    }

    /**
     * Appends a contiguous batch of entries with a single fsync.
     */
    public void appendAll(List<LogEntry> batch) throws IOException {
        Objects.requireNonNull(batch, "batch must not be null");
        if (batch.isEmpty()) {
            return;
        }

        lock.lock();
        try {
            ensureOpen();

            long expectedIndex = lastIndexLocked() + 1;
            List<byte[]> payloads = new ArrayList<>(batch.size());
            int totalBytes = 0;

            for (LogEntry entry : batch) {
                Objects.requireNonNull(entry, "batch entry must not be null");
                if (entry.index() != expectedIndex) {
                    throw new IllegalArgumentException(
                            "Non-contiguous WAL append: expected index=" + expectedIndex
                                    + ", got=" + entry.index());
                }
                byte[] payload = entry.toProto().toByteArray();
                if (payload.length > MAX_ENTRY_BYTES) {
                    throw new IllegalArgumentException(
                            "WAL entry exceeds max size (" + MAX_ENTRY_BYTES + " bytes): " + payload.length);
                }
                payloads.add(payload);
                totalBytes += HEADER_BYTES + payload.length;
                expectedIndex++;
            }

            ByteBuffer buffer = ByteBuffer.allocate(totalBytes);
            List<Long> newOffsets = new ArrayList<>(batch.size());
            long cursor = validEndOffset;

            for (byte[] payload : payloads) {
                newOffsets.add(cursor);
                int crc = computeFrameCrc(payload.length, payload);
                buffer.putInt(payload.length);
                buffer.putInt(crc);
                buffer.put(payload);
                cursor += HEADER_BYTES + payload.length;
            }
            buffer.flip();

            channel.position(validEndOffset);
            writeFully(channel, buffer);
            channel.force(true);

            entries.addAll(batch);
            offsets.addAll(newOffsets);
            validEndOffset = cursor;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Deletes the entry at {@code fromIndex} and all subsequent entries, truncating and fsyncing the WAL.
     */
    public void truncateFrom(long fromIndex) throws IOException {
        lock.lock();
        try {
            ensureOpen();
            if (fromIndex <= baseIndex) {
                throw new IllegalArgumentException(
                        "Cannot truncate compacted WAL index=" + fromIndex + " (baseIndex=" + baseIndex + ")");
            }
            long currentLast = lastIndexLocked();
            if (fromIndex > currentLast) {
                return;
            }
            int listIdx = (int) (fromIndex - baseIndex - 1);
            long targetOffset = offsets.get(listIdx);

            channel.truncate(targetOffset);
            channel.force(true);
            channel.position(targetOffset);

            entries.subList(listIdx, entries.size()).clear();
            offsets.subList(listIdx, offsets.size()).clear();
            validEndOffset = targetOffset;

            log.info("Truncated WAL from index={} (new lastIndex={}, bytes={})",
                    fromIndex, lastIndexLocked(), validEndOffset);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Atomically compacts the WAL prefix up to and including {@code snapshotIndex},
     * retaining any entries strictly after {@code snapshotIndex}.
     */
    public void compactUpTo(long snapshotIndex, long snapshotTerm) throws IOException {
        lock.lock();
        try {
            ensureOpen();
            if (snapshotIndex <= baseIndex) {
                return;
            }
            List<LogEntry> retained = new ArrayList<>();
            for (LogEntry entry : entries) {
                if (entry.index() > snapshotIndex) {
                    retained.add(entry);
                }
            }
            rewriteAtomicallyLocked(snapshotIndex, snapshotTerm, retained);
            log.info("Compacted WAL to baseIndex={} baseTerm={} (retained={} entries, bytes={})",
                    baseIndex, baseTerm, entries.size(), validEndOffset);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Atomically replaces the entire WAL with an empty compacted log anchored at
     * {@code (snapshotIndex, snapshotTerm)} (used when installing a snapshot from leader).
     */
    public void resetToSnapshot(long snapshotIndex, long snapshotTerm) throws IOException {
        lock.lock();
        try {
            ensureOpen();
            rewriteAtomicallyLocked(snapshotIndex, snapshotTerm, List.of());
            log.info("Reset WAL to snapshot anchor (baseIndex={}, baseTerm={})", baseIndex, baseTerm);
        } finally {
            lock.unlock();
        }
    }

    public Optional<LogEntry> get(long index) {
        lock.lock();
        try {
            if (index <= baseIndex || index > lastIndexLocked()) {
                return Optional.empty();
            }
            return Optional.of(entries.get((int) (index - baseIndex - 1)));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns the term at {@code index}, using {@code baseTerm} for {@code baseIndex}
     * (which is {@code 0} for an uncompacted empty log).
     */
    public OptionalLong termAt(long index) {
        lock.lock();
        try {
            if (index < baseIndex || index > lastIndexLocked()) {
                return OptionalLong.empty();
            }
            if (index == baseIndex) {
                return OptionalLong.of(baseTerm);
            }
            return OptionalLong.of(entries.get((int) (index - baseIndex - 1)).term());
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns an immutable copy of entries from {@code startIndex} through the end of the log.
     */
    public List<LogEntry> readFrom(long startIndex) {
        if (startIndex < 1) {
            throw new IllegalArgumentException("startIndex must be >= 1, got: " + startIndex);
        }
        lock.lock();
        try {
            if (startIndex <= baseIndex) {
                return List.copyOf(entries);
            }
            long currentLast = lastIndexLocked();
            if (startIndex > currentLast) {
                return List.of();
            }
            return List.copyOf(entries.subList((int) (startIndex - baseIndex - 1), entries.size()));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns up to {@code maxCount} most recent entries in index order (for snapshots/visualizers).
     */
    public List<LogEntry> recentEntries(int maxCount) {
        if (maxCount <= 0) {
            return List.of();
        }
        lock.lock();
        try {
            int size = entries.size();
            if (size == 0) {
                return List.of();
            }
            int from = Math.max(0, size - maxCount);
            return List.copyOf(entries.subList(from, size));
        } finally {
            lock.unlock();
        }
    }

    public long baseIndex() {
        lock.lock();
        try {
            return baseIndex;
        } finally {
            lock.unlock();
        }
    }

    public long baseTerm() {
        lock.lock();
        try {
            return baseTerm;
        } finally {
            lock.unlock();
        }
    }

    public long lastIndex() {
        lock.lock();
        try {
            return lastIndexLocked();
        } finally {
            lock.unlock();
        }
    }

    public long lastTerm() {
        lock.lock();
        try {
            return entries.isEmpty() ? baseTerm : entries.get(entries.size() - 1).term();
        } finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try {
            return entries.size();
        } finally {
            lock.unlock();
        }
    }

    public long fileSizeBytes() {
        lock.lock();
        try {
            return validEndOffset;
        } finally {
            lock.unlock();
        }
    }

    public Path filePath() {
        return filePath;
    }

    @Override
    public void close() throws IOException {
        lock.lock();
        try {
            if (!closed) {
                closed = true;
                channel.close();
            }
        } finally {
            lock.unlock();
        }
    }

    private long lastIndexLocked() {
        return baseIndex + entries.size();
    }

    private void ensureOpen() throws IOException {
        if (closed) {
            throw new IOException("WriteAheadLog is closed: " + filePath);
        }
    }

    private void rewriteAtomicallyLocked(long newBaseIndex, long newBaseTerm, List<LogEntry> retained)
            throws IOException {
        List<Long> newOffsets = new ArrayList<>(retained.size());
        long cursor = FILE_HEADER_BYTES;

        try (FileChannel tmp = FileChannel.open(
                tempFilePath,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE)) {
            writeFully(tmp, encodeFileHeader(newBaseIndex, newBaseTerm));
            for (LogEntry entry : retained) {
                byte[] payload = entry.toProto().toByteArray();
                ByteBuffer frame = ByteBuffer.allocate(HEADER_BYTES + payload.length);
                frame.putInt(payload.length);
                frame.putInt(computeFrameCrc(payload.length, payload));
                frame.put(payload);
                frame.flip();
                newOffsets.add(cursor);
                writeFully(tmp, frame);
                cursor += HEADER_BYTES + payload.length;
            }
            tmp.force(true);
        }

        // Close active handle before atomic move (required on Windows NTFS).
        channel.close();
        try {
            moveAtomically(tempFilePath, filePath);
        } finally {
            channel = openChannel(filePath);
            channel.position(cursor);
        }

        baseIndex = newBaseIndex;
        baseTerm = newBaseTerm;
        entries.clear();
        entries.addAll(retained);
        offsets.clear();
        offsets.addAll(newOffsets);
        validEndOffset = cursor;
    }

    private void recover() throws IOException {
        long fileSize = channel.size();
        if (fileSize == 0L) {
            writeFully(channel, encodeFileHeader(0L, 0L));
            channel.force(true);
            baseIndex = 0L;
            baseTerm = 0L;
            validEndOffset = FILE_HEADER_BYTES;
            return;
        }
        if (fileSize < FILE_HEADER_BYTES) {
            throw new WalCorruptionException("WAL file header truncated: size=" + fileSize);
        }

        ByteBuffer fileHeader = ByteBuffer.allocate(FILE_HEADER_BYTES);
        readFully(channel, fileHeader, 0L);
        fileHeader.flip();

        int magic = fileHeader.getInt();
        if (magic != FILE_MAGIC) {
            throw new WalCorruptionException("Invalid WAL file magic: 0x" + Integer.toHexString(magic));
        }
        int version = fileHeader.getInt();
        if (version != FILE_VERSION) {
            throw new WalCorruptionException("Unsupported WAL version: " + version);
        }
        baseIndex = fileHeader.getLong();
        baseTerm = fileHeader.getLong();
        if (baseIndex < 0 || baseTerm < 0) {
            throw new WalCorruptionException(
                    "Invalid WAL header anchor: baseIndex=" + baseIndex + ", baseTerm=" + baseTerm);
        }

        long pos = FILE_HEADER_BYTES;
        validEndOffset = FILE_HEADER_BYTES;
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        boolean truncatedTail = false;

        while (pos < fileSize) {
            long remaining = fileSize - pos;
            if (remaining < HEADER_BYTES) {
                log.warn("Detected partial WAL header at offset {} (remaining={} bytes); truncating torn tail",
                        pos, remaining);
                truncatedTail = true;
                break;
            }

            header.clear();
            readFully(channel, header, pos);
            header.flip();

            int payloadLength = header.getInt();
            int storedCrc = header.getInt();

            if (payloadLength <= 0 || payloadLength > MAX_ENTRY_BYTES) {
                if (payloadLength == 0 && isZeroFilledFrom(channel, pos, fileSize)) {
                    log.warn("Detected zero-filled WAL tail at offset {} ({} bytes); truncating torn tail",
                            pos, remaining);
                    truncatedTail = true;
                    break;
                }
                throw new WalCorruptionException(
                        "Invalid WAL payload length=" + payloadLength + " at offset " + pos);
            }

            long frameEnd = pos + HEADER_BYTES + payloadLength;
            if (frameEnd > fileSize) {
                log.warn("Detected truncated WAL payload at offset {} (expectedEnd={}, fileSize={}); truncating torn tail",
                        pos, frameEnd, fileSize);
                truncatedTail = true;
                break;
            }

            byte[] payload = new byte[payloadLength];
            readFully(channel, ByteBuffer.wrap(payload), pos + HEADER_BYTES);
            int computedCrc = computeFrameCrc(payloadLength, payload);

            if (computedCrc != storedCrc) {
                if (frameEnd == fileSize) {
                    log.warn("CRC mismatch on trailing WAL frame at offset {} (stored={}, computed={}); truncating torn tail",
                            pos, storedCrc, computedCrc);
                    truncatedTail = true;
                    break;
                }
                throw new WalCorruptionException(
                        "CRC mismatch in non-trailing WAL frame at offset " + pos
                                + " (stored=" + storedCrc + ", computed=" + computedCrc + ")");
            }

            LogEntry entry = parseEntry(payload, pos);
            long expectedIndex = lastIndexLocked() + 1L;
            if (entry.index() != expectedIndex) {
                throw new WalCorruptionException(
                        "Non-contiguous WAL entry during recovery at offset " + pos
                                + ": expected index=" + expectedIndex + ", got=" + entry.index());
            }

            entries.add(entry);
            offsets.add(pos);
            pos = frameEnd;
            validEndOffset = pos;
        }

        if (truncatedTail) {
            channel.truncate(validEndOffset);
            channel.force(true);
        }
        channel.position(validEndOffset);

        if (!entries.isEmpty() || baseIndex > 0) {
            log.info("Recovered {} WAL entries from {} (baseIndex={}, lastIndex={}, lastTerm={}, bytes={})",
                    entries.size(), filePath, baseIndex, lastIndexLocked(), lastTerm(), validEndOffset);
        }
    }

    private static ByteBuffer encodeFileHeader(long baseIndex, long baseTerm) {
        ByteBuffer header = ByteBuffer.allocate(FILE_HEADER_BYTES);
        header.putInt(FILE_MAGIC);
        header.putInt(FILE_VERSION);
        header.putLong(baseIndex);
        header.putLong(baseTerm);
        header.flip();
        return header;
    }

    private static LogEntry parseEntry(byte[] payload, long offset) throws WalCorruptionException {
        try {
            LogEntryProto proto = LogEntryProto.parseFrom(payload);
            return LogEntry.fromProto(proto);
        } catch (InvalidProtocolBufferException | IllegalArgumentException e) {
            throw new WalCorruptionException("Failed to decode WAL entry at offset " + offset, e);
        }
    }

    private static int computeFrameCrc(int length, byte[] data) {
        CRC32 crc32 = new CRC32();
        crc32.update((length >>> 24) & 0xFF);
        crc32.update((length >>> 16) & 0xFF);
        crc32.update((length >>> 8) & 0xFF);
        crc32.update(length & 0xFF);
        crc32.update(data, 0, data.length);
        return (int) crc32.getValue();
    }

    private static FileChannel openChannel(Path walFile) throws IOException {
        return FileChannel.open(
                walFile,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE);
    }

    private static void moveAtomically(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            log.warn("Atomic move not supported for {}; falling back to standard replace", target);
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }

    private static boolean isZeroFilledFrom(FileChannel channel, long startPos, long fileSize) throws IOException {
        long remaining = fileSize - startPos;
        if (remaining > MAX_ENTRY_BYTES) {
            return false;
        }
        ByteBuffer buf = ByteBuffer.allocate((int) Math.min(remaining, 8192));
        long cursor = startPos;
        while (cursor < fileSize) {
            buf.clear();
            int read = channel.read(buf, cursor);
            if (read == -1) {
                break;
            }
            buf.flip();
            while (buf.hasRemaining()) {
                if (buf.get() != 0) {
                    return false;
                }
            }
            cursor += read;
        }
        return true;
    }

    private static void readFully(FileChannel channel, ByteBuffer buffer, long position) throws IOException {
        long cursor = position;
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, cursor);
            if (read == -1) {
                throw new IOException("Unexpected EOF while reading WAL at offset " + cursor);
            }
            cursor += read;
        }
    }
}
