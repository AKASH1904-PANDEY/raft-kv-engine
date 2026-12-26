package com.raftlite.core;

import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable read-only point-in-time snapshot of a Raft node's state.
 *
 * <p>Used to keep the web visualizer (Phase 6) and diagnostics strictly decoupled from
 * live consensus locks.
 */
public record NodeSnapshot(
        String nodeId,
        NodeRole role,
        long currentTerm,
        String votedFor,
        String leaderId,
        long commitIndex,
        long lastApplied,
        long lastLogIndex,
        long lastLogTerm,
        boolean alive,
        List<LogEntry> recentEntries,
        Set<String> partitionedFrom,
        long timestampMs
) {

    public NodeSnapshot {
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("nodeId must be non-blank");
        }
        Objects.requireNonNull(role, "role must not be null");
        if (currentTerm < 0) {
            throw new IllegalArgumentException("currentTerm must be >= 0");
        }
        if (commitIndex < 0 || lastApplied < 0 || lastLogIndex < 0 || lastLogTerm < 0) {
            throw new IllegalArgumentException("Log indices and terms must be >= 0");
        }
        recentEntries = (recentEntries == null) ? List.of() : List.copyOf(recentEntries);
        partitionedFrom = (partitionedFrom == null) ? Set.of() : Set.copyOf(partitionedFrom);
    }
}
