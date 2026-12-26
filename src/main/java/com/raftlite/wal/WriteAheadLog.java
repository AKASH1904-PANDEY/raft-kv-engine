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
import java.nio.file.Files;
import java.nio.file.Path;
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
 * <p>On-disk frame format (repeated sequentially for 1-based contiguous Raft log entries):
 * <pre>
 *   [int32 payloadLength]   // serialized LogEntryProto byte length
 *   [int32 crc32]           // CRC32 checksum of payload bytes
 *   [byte[payloadLength]]   // LogEntryProto bytes
 * </pre>
 *
 * <p>Safety &amp; recovery properties:
 * <ul>
 *   <li>Every append and truncation calls {@link FileChannel#force(boolean)} before returning.</li>
 *   <li>Torn writes at the tail (partial header, truncated payload, or bad CRC on the final frame)
 *       are automatically truncated back to the last intact frame during open/recovery.</li>
 *   <li>Corruption in a non-trailing frame throws {@link WalCorruptionException} rather than
 *       silently discarding subsequent valid entries.</li>
 *   <li>All operations are guarded by a {@link ReentrantLock}.</li>
 * </ul>
 */
public final class WriteAheadLog implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(WriteAheadLog.class);

    static final int HEADER_BYTES = Integer.BYTES + Integer.BYTES; // length + crc32
    static final int MAX_ENTRY_BYTES = 16 * 1024 * 1024; // 16 MiB sanity guard

    private final Path filePath;
    private final FileChannel channel;
    private final ReentrantLock lock = new ReentrantLock();

    private final List<LogEntry> entries = new ArrayList<>();
    private final List<Long> offsets = new ArrayList<>();
    private long validEndOffset = 0L;
    private boolean closed = false;

    private WriteAheadLog(Path filePath, FileChannel channel) throws IOException {
        this.filePath = filePath;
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
        FileChannel channel = FileChannel.open(
                walFile,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE);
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
                int crc = computeCrc(payload);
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
     * Used during Raft §5.3 AppendEntries conflict resolution.
     */
    public void truncateFrom(long fromIndex) throws IOException {
        if (fromIndex < 1) {
            throw new IllegalArgumentException("fromIndex must be >= 1, got: " + fromIndex);
        }

        lock.lock();
        try {
            ensureOpen();
            if (fromIndex > entries.size()) {
                return;
            }
            int listIdx = (int) (fromIndex - 1);
            long targetOffset = offsets.get(listIdx);

            channel.truncate(targetOffset);
            channel.force(true);
            channel.position(targetOffset);

            entries.subList(listIdx, entries.size()).clear();
            offsets.subList(listIdx, offsets.size()).clear();
            validEndOffset = targetOffset;

            log.info("Truncated WAL from index={} (new lastIndex={}, bytes={})",
                    fromIndex, entries.size(), validEndOffset);
        } finally {
            lock.unlock();
        }
    }

    public Optional<LogEntry> get(long index) {
        lock.lock();
        try {
            if (index < 1 || index > entries.size()) {
                return Optional.empty();
            }
            return Optional.of(entries.get((int) (index - 1)));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns the term at {@code index}, using {@code 0} for the empty-log sentinel index {@code 0}.
     */
    public OptionalLong termAt(long index) {
        if (index < 0) {
            return OptionalLong.empty();
        }
        if (index == 0) {
            return OptionalLong.of(0L);
        }
        lock.lock();
        try {
            if (index > entries.size()) {
                return OptionalLong.empty();
            }
            return OptionalLong.of(entries.get((int) (index - 1)).term());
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
            if (startIndex > entries.size()) {
                return List.of();
            }
            return List.copyOf(entries.subList((int) (startIndex - 1), entries.size()));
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
            return entries.isEmpty() ? 0L : entries.get(entries.size() - 1).term();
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
        return entries.size();
    }

    private void ensureOpen() throws IOException {
        if (closed) {
            throw new IOException("WriteAheadLog is closed: " + filePath);
        }
    }

    private void recover() throws IOException {
        long fileSize = channel.size();
        long pos = 0L;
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
            int computedCrc = computeCrc(payload);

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
            long expectedIndex = entries.size() + 1L;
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

        if (!entries.isEmpty()) {
            log.info("Recovered {} WAL entries from {} (lastIndex={}, lastTerm={}, bytes={})",
                    entries.size(), filePath, lastIndexLocked(),
                    entries.get(entries.size() - 1).term(), validEndOffset);
        }
    }

    private static LogEntry parseEntry(byte[] payload, long offset) throws WalCorruptionException {
        try {
            LogEntryProto proto = LogEntryProto.parseFrom(payload);
            return LogEntry.fromProto(proto);
        } catch (InvalidProtocolBufferException | IllegalArgumentException e) {
            throw new WalCorruptionException("Failed to decode WAL entry at offset " + offset, e);
        }
    }

    private static int computeCrc(byte[] data) {
        CRC32 crc32 = new CRC32();
        crc32.update(data, 0, data.length);
        return (int) crc32.getValue();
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
