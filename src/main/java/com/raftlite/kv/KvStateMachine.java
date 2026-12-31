package com.raftlite.kv;

import com.raftlite.core.ApplyResult;
import com.raftlite.core.Command;
import com.raftlite.core.LogEntry;
import com.raftlite.core.SnapshotData;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Deterministic in-memory key-value state machine backed by a {@link ConcurrentHashMap}.
 *
 * <p>Features:
 * <ul>
 *   <li>Strict Raft index-order application guarded by {@link ReentrantLock}.</li>
 *   <li>Bounded {@code request_id} deduplication cache for exactly-once client retries.</li>
 *   <li>Atomic {@code CAS} (compare-and-swap) and {@code INCR} (signed 64-bit counter) commands.</li>
 *   <li>Deterministic snapshot creation and restoration for log compaction.</li>
 * </ul>
 */
public final class KvStateMachine {

    public static final int DEFAULT_MAX_DEDUP_ENTRIES = 10_000;

    private final ConcurrentHashMap<String, String> store = new ConcurrentHashMap<>();
    private final ReentrantLock applyLock = new ReentrantLock();
    private final int maxDedupEntries;
    private final LinkedHashMap<String, ApplyResult> dedupCache;
    private volatile long lastApplied = 0L;

    public KvStateMachine() {
        this(DEFAULT_MAX_DEDUP_ENTRIES);
    }

    public KvStateMachine(int maxDedupEntries) {
        this.maxDedupEntries = Math.max(100, maxDedupEntries);
        this.dedupCache = new LinkedHashMap<>(128, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, ApplyResult> eldest) {
                return size() > KvStateMachine.this.maxDedupEntries;
            }
        };
    }

    /**
     * Applies a committed Raft log entry to the state machine.
     *
     * @return {@code true} if newly applied, or {@code false} if skipped ({@code index <= lastApplied}).
     */
    public boolean apply(LogEntry entry) {
        return applyWithResult(entry).applied();
    }

    /**
     * Applies a committed entry and returns the deterministic execution result (including CAS/INCR output).
     */
    public ApplyResult applyWithResult(LogEntry entry) {
        Objects.requireNonNull(entry, "entry must not be null");
        applyLock.lock();
        try {
            if (entry.index() <= lastApplied) {
                return ApplyResult.skipped();
            }
            if (entry.index() > lastApplied + 1) {
                throw new IllegalStateException(
                        "Cannot apply log entry out of order: lastApplied=" + lastApplied
                                + ", entryIndex=" + entry.index());
            }

            Command cmd = entry.command();
            String reqId = cmd.requestId();
            if (reqId != null && !reqId.isBlank()) {
                ApplyResult previous = dedupCache.get(reqId);
                if (previous != null) {
                    lastApplied = entry.index();
                    return previous.asDuplicate();
                }
            }

            ApplyResult result = executeCommandLocked(cmd);
            if (reqId != null && !reqId.isBlank()) {
                dedupCache.put(reqId, result);
            }
            lastApplied = entry.index();
            return result;
        } finally {
            applyLock.unlock();
        }
    }

    private ApplyResult executeCommandLocked(Command cmd) {
        return switch (cmd.type()) {
            case PUT -> {
                store.put(cmd.key(), cmd.value());
                yield ApplyResult.ok(cmd.value());
            }
            case DELETE -> {
                store.remove(cmd.key());
                yield ApplyResult.ok("");
            }
            case NOOP -> ApplyResult.ok("");
            case CAS -> {
                String current = store.get(cmd.key());
                String normalizedCurrent = (current == null) ? "" : current;
                boolean matches = Objects.equals(normalizedCurrent, cmd.expectedValue());
                if (matches) {
                    store.put(cmd.key(), cmd.value());
                    yield ApplyResult.cas(true, cmd.value());
                }
                yield ApplyResult.cas(false, normalizedCurrent);
            }
            case INCR -> {
                String current = store.get(cmd.key());
                long base = 0L;
                if (current != null && !current.isBlank()) {
                    try {
                        base = Long.parseLong(current.trim());
                    } catch (NumberFormatException e) {
                        base = 0L;
                    }
                }
                long updated = base + cmd.delta();
                String formatted = Long.toString(updated);
                store.put(cmd.key(), formatted);
                yield ApplyResult.ok(formatted);
            }
        };
    }

    public Optional<String> get(String key) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("key must be non-blank");
        }
        return Optional.ofNullable(store.get(key));
    }

    public long lastApplied() {
        return lastApplied;
    }

    public int size() {
        return store.size();
    }

    public Map<String, String> snapshot() {
        applyLock.lock();
        try {
            return Collections.unmodifiableMap(new LinkedHashMap<>(store));
        } finally {
            applyLock.unlock();
        }
    }

    public SnapshotData createSnapshot(long lastIncludedIndex, long lastIncludedTerm) {
        applyLock.lock();
        try {
            Set<String> reqIds = new LinkedHashSet<>(dedupCache.keySet());
            return new SnapshotData(lastIncludedIndex, lastIncludedTerm, new LinkedHashMap<>(store), reqIds);
        } finally {
            applyLock.unlock();
        }
    }

    public void restoreFromSnapshot(SnapshotData snapshot) {
        Objects.requireNonNull(snapshot, "snapshot must not be null");
        applyLock.lock();
        try {
            store.clear();
            store.putAll(snapshot.state());
            dedupCache.clear();
            for (String reqId : snapshot.appliedRequestIds()) {
                dedupCache.put(reqId, ApplyResult.ok(""));
            }
            lastApplied = snapshot.lastIncludedIndex();
        } finally {
            applyLock.unlock();
        }
    }

    public void reset() {
        applyLock.lock();
        try {
            store.clear();
            dedupCache.clear();
            lastApplied = 0L;
        } finally {
            applyLock.unlock();
        }
    }
}
