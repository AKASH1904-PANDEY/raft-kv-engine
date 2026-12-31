package com.raftlite.wal;

import com.raftlite.core.SnapshotData;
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
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32;

/**
 * Durable atomic store for compacted Raft {@link SnapshotData}.
 *
 * <p>Binary format:
 * <pre>
 *   [int32 magic = 0x52534E50 ("RSNP")]
 *   [int32 version = 1]
 *   [int64 lastIncludedIndex]
 *   [int64 lastIncludedTerm]
 *   [int32 kvCount]
 *   for each kv entry:
 *     [int32 keyLen][utf8 key][int32 valLen][utf8 val]
 *   [int32 reqIdCount]
 *   for each appliedRequestId:
 *     [int32 idLen][utf8 id]
 *   [int32 crc32] (over all preceding bytes)
 * </pre>
 */
public final class SnapshotStore {

    private static final Logger log = LoggerFactory.getLogger(SnapshotStore.class);
    private static final int MAGIC = 0x52534E50; // "RSNP"
    private static final int VERSION = 1;
    private static final int HEADER_BYTES = Integer.BYTES + Integer.BYTES + Long.BYTES + Long.BYTES + Integer.BYTES;

    private final Path filePath;
    private final Path tempFilePath;
    private final ReentrantLock lock = new ReentrantLock();
    private SnapshotData cached;

    public SnapshotStore(Path filePath) throws IOException {
        this.filePath = Objects.requireNonNull(filePath, "filePath must not be null");
        Path parent = filePath.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        this.tempFilePath = filePath.resolveSibling(filePath.getFileName() + ".tmp");
        this.cached = readFromDisk();
    }

    public SnapshotData load() {
        lock.lock();
        try {
            return cached;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Atomically writes and fsyncs {@code snapshot} to disk before updating the in-memory cache.
     */
    public void save(SnapshotData snapshot) throws IOException {
        Objects.requireNonNull(snapshot, "snapshot must not be null");
        lock.lock();
        try {
            if (snapshot.lastIncludedIndex() < cached.lastIncludedIndex()) {
                throw new IllegalStateException(
                        "Refusing to persist older snapshot: current=" + cached.lastIncludedIndex()
                                + ", next=" + snapshot.lastIncludedIndex());
            }
            byte[] encoded = encode(snapshot);
            try (FileChannel channel = FileChannel.open(
                    tempFilePath,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE)) {
                ByteBuffer buffer = ByteBuffer.wrap(encoded);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            }
            moveAtomically(tempFilePath, filePath);
            cached = snapshot;
            log.info("Saved snapshot (lastIncludedIndex={}, lastIncludedTerm={}, keys={}, bytes={})",
                    snapshot.lastIncludedIndex(), snapshot.lastIncludedTerm(),
                    snapshot.state().size(), encoded.length);
        } finally {
            lock.unlock();
        }
    }

    public Path filePath() {
        return filePath;
    }

    private SnapshotData readFromDisk() throws IOException {
        if (!Files.exists(filePath)) {
            return SnapshotData.empty();
        }
        byte[] bytes = Files.readAllBytes(filePath);
        return decode(bytes);
    }

    private static byte[] encode(SnapshotData snapshot) {
        int payloadSize = HEADER_BYTES + Integer.BYTES; // + reqIdCount
        byte[][] keyBytes = new byte[snapshot.state().size()][];
        byte[][] valBytes = new byte[snapshot.state().size()][];
        int kvIdx = 0;
        for (Map.Entry<String, String> entry : snapshot.state().entrySet()) {
            byte[] k = entry.getKey().getBytes(StandardCharsets.UTF_8);
            byte[] v = entry.getValue().getBytes(StandardCharsets.UTF_8);
            keyBytes[kvIdx] = k;
            valBytes[kvIdx] = v;
            payloadSize += Integer.BYTES + k.length + Integer.BYTES + v.length;
            kvIdx++;
        }

        byte[][] reqBytes = new byte[snapshot.appliedRequestIds().size()][];
        int rIdx = 0;
        for (String reqId : snapshot.appliedRequestIds()) {
            byte[] r = reqId.getBytes(StandardCharsets.UTF_8);
            reqBytes[rIdx++] = r;
            payloadSize += Integer.BYTES + r.length;
        }

        ByteBuffer buf = ByteBuffer.allocate(payloadSize + Integer.BYTES);
        buf.putInt(MAGIC);
        buf.putInt(VERSION);
        buf.putLong(snapshot.lastIncludedIndex());
        buf.putLong(snapshot.lastIncludedTerm());
        buf.putInt(keyBytes.length);
        for (int i = 0; i < keyBytes.length; i++) {
            buf.putInt(keyBytes[i].length);
            buf.put(keyBytes[i]);
            buf.putInt(valBytes[i].length);
            buf.put(valBytes[i]);
        }
        buf.putInt(reqBytes.length);
        for (byte[] req : reqBytes) {
            buf.putInt(req.length);
            buf.put(req);
        }

        int crc = computeCrc(buf.array(), 0, payloadSize);
        buf.putInt(crc);
        return buf.array();
    }

    private static SnapshotData decode(byte[] bytes) throws IOException {
        if (bytes.length < HEADER_BYTES + Integer.BYTES + Integer.BYTES) {
            throw new WalCorruptionException("Snapshot file truncated: size=" + bytes.length);
        }
        int payloadLen = bytes.length - Integer.BYTES;
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        int magic = buf.getInt();
        if (magic != MAGIC) {
            throw new WalCorruptionException("Invalid snapshot magic: 0x" + Integer.toHexString(magic));
        }
        int version = buf.getInt();
        if (version != VERSION) {
            throw new WalCorruptionException("Unsupported snapshot version: " + version);
        }

        int storedCrc = ByteBuffer.wrap(bytes, payloadLen, Integer.BYTES).getInt();
        int computedCrc = computeCrc(bytes, 0, payloadLen);
        if (storedCrc != computedCrc) {
            throw new WalCorruptionException(
                    "Snapshot CRC mismatch: stored=" + storedCrc + ", computed=" + computedCrc);
        }

        long lastIncludedIndex = buf.getLong();
        long lastIncludedTerm = buf.getLong();
        int kvCount = buf.getInt();
        if (kvCount < 0) {
            throw new WalCorruptionException("Invalid snapshot kvCount: " + kvCount);
        }
        Map<String, String> state = new LinkedHashMap<>(kvCount);
        for (int i = 0; i < kvCount; i++) {
            String key = readString(buf, payloadLen);
            String val = readString(buf, payloadLen);
            state.put(key, val);
        }

        int reqCount = buf.getInt();
        if (reqCount < 0) {
            throw new WalCorruptionException("Invalid snapshot reqCount: " + reqCount);
        }
        Set<String> reqIds = new LinkedHashSet<>(reqCount);
        for (int i = 0; i < reqCount; i++) {
            reqIds.add(readString(buf, payloadLen));
        }

        return new SnapshotData(lastIncludedIndex, lastIncludedTerm, state, reqIds);
    }

    private static String readString(ByteBuffer buf, int limit) throws WalCorruptionException {
        if (buf.position() + Integer.BYTES > limit) {
            throw new WalCorruptionException("Truncated string length in snapshot");
        }
        int len = buf.getInt();
        if (len < 0 || buf.position() + len > limit) {
            throw new WalCorruptionException("Invalid string length in snapshot: " + len);
        }
        byte[] data = new byte[len];
        buf.get(data);
        return new String(data, StandardCharsets.UTF_8);
    }

    private static int computeCrc(byte[] data, int offset, int length) {
        CRC32 crc32 = new CRC32();
        crc32.update(data, offset, length);
        return (int) crc32.getValue();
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
