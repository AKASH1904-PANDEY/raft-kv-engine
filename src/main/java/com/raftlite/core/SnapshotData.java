package com.raftlite.core;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * Immutable compacted snapshot of the Raft KV state machine and deduplication table.
 */
public record SnapshotData(
        long lastIncludedIndex,
        long lastIncludedTerm,
        Map<String, String> state,
        Set<String> appliedRequestIds
) {
    public SnapshotData {
        if (lastIncludedIndex < 0) {
            throw new IllegalArgumentException("lastIncludedIndex must be >= 0, got: " + lastIncludedIndex);
        }
        if (lastIncludedTerm < 0) {
            throw new IllegalArgumentException("lastIncludedTerm must be >= 0, got: " + lastIncludedTerm);
        }
        state = (state == null)
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(state));
        appliedRequestIds = (appliedRequestIds == null)
                ? Set.of()
                : Collections.unmodifiableSet(new LinkedHashSet<>(appliedRequestIds));
    }

    public static SnapshotData empty() {
        return new SnapshotData(0L, 0L, Map.of(), Set.of());
    }
}
