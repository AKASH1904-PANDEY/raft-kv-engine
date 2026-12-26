package com.raftlite.kv;

import com.raftlite.core.Command;
import com.raftlite.core.LogEntry;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Deterministic in-memory key-value state machine backed by a {@link ConcurrentHashMap}.
 *
 * <p>Writes are strictly serialized in Raft log-index order via a {@link ReentrantLock}, ensuring
 * idempotent replay and gap detection. Point reads are lock-free against the underlying map.
 */
public final class KvStateMachine {

    private final ConcurrentHashMap<String, String> store = new ConcurrentHashMap<>();
    private final ReentrantLock applyLock = new ReentrantLock();
    private volatile long lastApplied = 0L;

    /**
     * Applies a committed Raft log entry to the state machine.
     *
     * @return {@code true} if the entry was newly applied, or {@code false} if skipped as an
     *         already-applied duplicate ({@code entry.index() <= lastApplied}).
     */
    public boolean apply(LogEntry entry) {
        Objects.requireNonNull(entry, "entry must not be null");
        applyLock.lock();
        try {
            if (entry.index() <= lastApplied) {
                return false;
            }
            if (entry.index() > lastApplied + 1) {
                throw new IllegalStateException(
                        "Cannot apply log entry out of order: lastApplied=" + lastApplied
                                + ", entryIndex=" + entry.index());
            }

            Command cmd = entry.command();
            switch (cmd.type()) {
                case PUT -> store.put(cmd.key(), cmd.value());
                case DELETE -> store.remove(cmd.key());
                case NOOP -> {
                    // Raft §5.4.2 barrier entry: advances lastApplied without mutating KV state.
                }
            }
            lastApplied = entry.index();
            return true;
        } finally {
            applyLock.unlock();
        }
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

    /**
     * Returns an immutable copy of the current key-value map for read-only inspection.
     */
    public Map<String, String> snapshot() {
        applyLock.lock();
        try {
            return Collections.unmodifiableMap(new LinkedHashMap<>(store));
        } finally {
            applyLock.unlock();
        }
    }

    /**
     * Clears all state and resets {@code lastApplied} back to {@code 0}.
     */
    public void reset() {
        applyLock.lock();
        try {
            store.clear();
            lastApplied = 0L;
        } finally {
            applyLock.unlock();
        }
    }
}
